package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.pool.AbstractChannelPoolHandler;
import io.netty.channel.pool.ChannelPool;
import io.netty.channel.pool.SimpleChannelPool;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.UnaryOperator;

/// OTLP/HTTP with binary protobuf over HTTP/1.1, on a pool of Netty connections. Each connection
/// carries one request at a time, so the pool grows to the number of concurrent exports.
final class HttpWire implements Wire {

    private final EventLoopGroup loops;
    private final ChannelPool pool;
    private final String authority;
    private final String basePath;
    private final boolean gzip;
    private final boolean respectHints;

    HttpWire(OtlpExporterConfig config) {
        var tls = NettyTls.client(config.tls(), UnaryOperator.identity());
        var maxResponse = Math.toIntExact(config.maxResponseBytes());
        loops = new MultiThreadIoEventLoopGroup(
                new DefaultThreadFactory("otlp-http-client", true), NioIoHandler.newFactory());
        var bootstrap = new Bootstrap()
                .group(loops)
                .channel(NioSocketChannel.class)
                // As in the HTTP server, a native image needs this allocator.
                .option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS,
                        Math.clamp(config.timeout().perAttempt().toMillis(), 1, Integer.MAX_VALUE))
                .remoteAddress(config.host(), config.port());
        pool = new SimpleChannelPool(bootstrap, new AbstractChannelPoolHandler() {
            @Override
            public void channelCreated(Channel channel) {
                if (tls != null) {
                    channel.pipeline().addLast(tls.newHandler(channel.alloc(), config.host(), config.port()));
                }
                channel.pipeline().addLast(
                        new HttpClientCodec(),
                        new HttpObjectAggregator(maxResponse),
                        new IdleStateHandler(0, 0, IDLE_LIMIT.toSeconds(), TimeUnit.SECONDS),
                        new PooledConnection(HttpWire.this));
            }
        });
        var defaultPort = tls == null ? 80 : 443;
        var host = config.host().contains(":") && !config.host().startsWith("[")
                ? "[" + config.host() + "]"
                : config.host();
        authority = config.port() == defaultPort ? host : host + ":" + config.port();
        basePath = config.path();
        gzip = config.compression() == Compression.GZIP;
        respectHints = config.retry().respectServerRetryAfter();
    }

    @Override
    public Outcome send(Request request, Duration timeout) throws InterruptedException {
        var outcome = new CompletableFuture<Outcome>();
        dispatch(new HttpExchange(request, message(request), respectHints, outcome));
        try {
            return outcome.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException late) {
            // Cancelling fails when the response has come in the meantime.
            return outcome.cancel(false)
                    ? new Outcome.Failed(RetryRules.Decision.RETRY,
                            "OTLP/HTTP export got no response within " + timeout, null)
                    : outcome.resultNow();
        } catch (InterruptedException abandoned) {
            outcome.cancel(false);
            throw abandoned;
        } catch (ExecutionException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /// Sends the request over the next free connection.
    void dispatch(HttpExchange exchange) {
        pool.acquire().addListener(acquired -> {
            if (acquired.isSuccess()) {
                var channel = (Channel) acquired.getNow();
                channel.eventLoop().execute(() -> channel.pipeline().get(PooledConnection.class).carry(exchange));
            } else {
                exchange.fail(acquired.cause());
            }
        });
    }

    /// Takes back a connection that can carry another request.
    void release(Channel channel) {
        pool.release(channel);
    }

    private FullHttpRequest message(Request request) {
        var message = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST,
                basePath + OtlpHttpPaths.of(request.signal()), Unpooled.wrappedBuffer(request.body()));
        message.headers().set(HttpHeaderNames.USER_AGENT, USER_AGENT);
        request.headers().forEach(message.headers()::set);
        message.headers()
                .set(HttpHeaderNames.HOST, authority)
                .set(HttpHeaderNames.CONTENT_TYPE, OtlpHttpPaths.contentType(WireEncoding.PROTOBUF))
                .setInt(HttpHeaderNames.CONTENT_LENGTH, request.body().length);
        if (gzip) {
            message.headers().set(HttpHeaderNames.CONTENT_ENCODING, HttpHeaderValues.GZIP);
        }
        return message;
    }

    @Override
    public void close(TimeBudget budget) throws InterruptedException {
        pool.close();
        loops.shutdownGracefully(0, budget.remainingNanos(), TimeUnit.NANOSECONDS)
                .await(budget.remainingNanos(), TimeUnit.NANOSECONDS);
    }
}
