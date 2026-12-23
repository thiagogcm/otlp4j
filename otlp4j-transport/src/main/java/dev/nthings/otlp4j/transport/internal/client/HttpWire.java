package dev.nthings.otlp4j.transport.internal.client;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.Status;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.pool.AbstractChannelPoolHandler;
import io.netty.channel.pool.ChannelPool;
import io.netty.channel.pool.SimpleChannelPool;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.TooLongHttpContentException;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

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
                        new Connection());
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
    public CompletableFuture<Outcome> send(Request request, Duration timeout) {
        var exchange = new Exchange(request, message(request), new CompletableFuture<>());
        exchange.outcome.completeOnTimeout(
                new Outcome.Failed(RetryRules.Decision.RETRY, "OTLP/HTTP export got no response within " + timeout, null),
                timeout.toNanos(), TimeUnit.NANOSECONDS);
        dispatch(exchange);
        return exchange.outcome;
    }

    private void dispatch(Exchange exchange) {
        pool.acquire().addListener(acquired -> {
            if (acquired.isSuccess()) {
                var channel = (Channel) acquired.getNow();
                channel.eventLoop().execute(() -> channel.pipeline().get(Connection.class).carry(exchange));
            } else {
                exchange.outcome.complete(unreachable(acquired.cause()));
            }
        });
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

    /// One attempt on its way through a connection.
    private static final class Exchange {

        private final Request request;
        private final FullHttpRequest message;
        private final CompletableFuture<Outcome> outcome;
        private boolean sent;

        Exchange(Request request, FullHttpRequest message, CompletableFuture<Outcome> outcome) {
            this.request = request;
            this.message = message;
            this.outcome = outcome;
        }
    }

    /// One pooled connection. All of its state belongs to the connection's event loop. A connection that
    /// is to be closed does not go back to the pool, which would hand it out until the close is done.
    private final class Connection extends SimpleChannelInboundHandler<FullHttpResponse> {

        private ChannelHandlerContext ctx;
        private @Nullable Exchange current;
        private boolean closing;

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            this.ctx = ctx;
        }

        void carry(Exchange exchange) {
            if (exchange.outcome.isDone()) {
                pool.release(ctx.channel());
                return;
            }
            if (closing) {
                // It went idle, or the endpoint closed it, just as the pool handed it out.
                dispatch(exchange);
                return;
            }
            current = exchange;
            ctx.writeAndFlush(exchange.message).addListener(written -> {
                exchange.sent = written.isSuccess();
                if (!written.isSuccess()) {
                    fail(exchange, written.cause());
                }
            });
            // An attempt that times out or is cancelled leaves a response nobody waits for, so its
            // connection cannot be used again.
            exchange.outcome.whenComplete((outcome, failure) -> {
                if (ctx.executor().inEventLoop()) {
                    fail(exchange, new ClosedChannelException());
                } else {
                    ctx.executor().execute(() -> fail(exchange, new ClosedChannelException()));
                }
            });
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpResponse response) {
            var exchange = current;
            if (exchange == null) {
                close();
            } else if (response.decoderResult().isFailure()) {
                fail(exchange, response.decoderResult().cause());
            } else if (response.status().codeClass() != HttpStatusClass.INFORMATIONAL) {
                current = null;
                var outcome = answered(exchange.request, response);
                // An endpoint may answer before it has read the whole request, and then not read on.
                if (HttpUtil.isKeepAlive(response) && exchange.sent) {
                    pool.release(ctx.channel());
                } else {
                    close();
                }
                exchange.outcome.complete(outcome);
            }
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
            if (event instanceof IdleStateEvent && current == null) {
                close();
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            closing = true;
            if (current != null) {
                fail(current, new ClosedChannelException());
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            if (current != null) {
                fail(current, cause);
            } else {
                close();
            }
        }

        /// Ends `exchange` and its connection, unless the exchange has ended already.
        private void fail(Exchange exchange, Throwable cause) {
            if (exchange == current) {
                current = null;
                close();
                exchange.outcome.complete(unreachable(cause));
            }
        }

        private void close() {
            closing = true;
            ctx.close();
        }
    }

    private Outcome answered(Request request, FullHttpResponse response) {
        var code = response.status().code();
        var body = ByteBufUtil.getBytes(response.content());
        if (response.status().codeClass() != HttpStatusClass.SUCCESS) {
            return new Outcome.Failed(
                    RetryRules.http(code, response.headers().get(HttpHeaderNames.RETRY_AFTER), respectHints),
                    "OTLP/HTTP export of " + request.signal().signalName() + " rejected: HTTP " + code + reason(body),
                    null);
        }
        // The status says the endpoint has the data. A body that is no OTLP response adds nothing to it.
        var contentType = HttpUtil.getMimeType(response);
        if (body.length == 0 || contentType == null || OtlpHttpPaths.encoding(contentType) != WireEncoding.PROTOBUF) {
            return new Outcome.Settled(DeliveryResult.accepted(request.provenance()));
        }
        try {
            return new Outcome.Settled(request.resultOf(body));
        } catch (InvalidProtocolBufferException e) {
            // The endpoint has the data, so another attempt would only duplicate it.
            return new Outcome.Failed(RetryRules.Decision.PERMANENT,
                    "OTLP/HTTP export returned HTTP " + code + " with an unreadable response: " + e.getMessage(), e);
        }
    }

    /// The explanation in an error response, which is a [Status] message from an OTLP endpoint and may be
    /// plain text from anything in front of it.
    private static String reason(byte[] body) {
        var reason = new String(body, StandardCharsets.UTF_8).strip();
        try {
            var message = Status.parseFrom(body).getMessage();
            reason = message.isBlank() ? reason : message;
        } catch (InvalidProtocolBufferException e) {
            // Plain text.
        }
        return reason.isEmpty() ? "" : " - " + reason;
    }

    private static Outcome unreachable(Throwable failure) {
        return failure instanceof TooLongHttpContentException
                ? new Outcome.Failed(RetryRules.Decision.PERMANENT,
                        "OTLP/HTTP export response exceeds the configured maxResponseBytes", failure)
                : new Outcome.Failed(RetryRules.Decision.RETRY, "OTLP/HTTP export failed in transit: " + failure, failure);
    }

    @Override
    public void close(TimeBudget budget) throws InterruptedException {
        pool.close();
        loops.shutdownGracefully(0, budget.remainingNanos(), TimeUnit.NANOSECONDS)
                .await(budget.remainingNanos(), TimeUnit.NANOSECONDS);
    }
}
