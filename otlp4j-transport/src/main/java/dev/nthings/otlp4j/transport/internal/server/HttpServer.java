package dev.nthings.otlp4j.transport.internal.server;

import com.google.rpc.Status;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.GlobalEventExecutor;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/// OTLP/HTTP over HTTP/1.1, on Netty. The content type of a request says whether it is binary protobuf or
/// JSON, and the answer uses the same.
///
/// | Reply | HTTP status |
/// | --- | --- |
/// | [Reply.Answered] | `200` |
/// | [Reply.AtCapacity] | `429`, with `Retry-After` when there is a hint |
/// | [Reply.Malformed], a body that does not inflate, or a profiles version this server cannot read | `400` |
/// | [Reply.Refused] | `503` with `Retry-After` when retryable, else `400` or `500` |
/// | None within the time limit | `503` |
///
/// Requests this receiver does not serve get `404`, `405` or `415`, and an oversized one `413`. Every
/// error carries a [Status] message, as OTLP/HTTP requires. Requests run on virtual threads, so neither a
/// blocking consumer nor a large parse holds up a connection's event loop.
final class HttpServer implements WireServer {

    private final OtlpReceiverConfig config;
    private final HttpExports exports;
    private final @Nullable SslContext tls;
    private final ChannelGroup connections = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE, true);
    private volatile boolean draining;
    private @Nullable EventLoopGroup loops;
    private @Nullable Channel listener;

    HttpServer(OtlpReceiverConfig config, List<ExportEndpoint<?, ?, ?>> endpoints) {
        this.config = config;
        this.exports = new HttpExports(config, endpoints);
        this.tls = NettyTls.server(config.tls(), config.clientAuth(), UnaryOperator.identity());
    }

    @Override
    public void start() throws IOException {
        loops = new MultiThreadIoEventLoopGroup(
                new DefaultThreadFactory("otlp-http-server", true), NioIoHandler.newFactory());
        var bound = new ServerBootstrap()
                .group(loops)
                .channel(NioServerSocketChannel.class)
                // grpc-java's choice as well. Netty's default allocator cannot free its buffers in a
                // native image, which leaves the event loops unable to stop.
                .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .childHandler(new ChannelInitializer<>() {
                    @Override
                    protected void initChannel(Channel channel) {
                        connections.add(channel);
                        if (tls != null) {
                            channel.pipeline().addLast(tls.newHandler(channel.alloc()));
                        }
                        HttpConnection.open(channel, exports, config, () -> draining);
                    }
                })
                .bind(WireServer.bindAddress(config))
                .awaitUninterruptibly();
        if (!bound.isSuccess()) {
            loops.shutdownGracefully(0, 1, TimeUnit.SECONDS);
            throw new IOException("failed to bind the OTLP/HTTP receiver", bound.cause());
        }
        listener = bound.channel();
    }

    @Override
    public int port() {
        return ((InetSocketAddress) listener.localAddress()).getPort();
    }

    @Override
    public void stop(Duration limit) throws InterruptedException {
        draining = true;
        listener.close().await();
        connections.forEach(HttpConnection::drain);
        if (!connections.newCloseFuture().await(limit.toNanos(), TimeUnit.NANOSECONDS)) {
            connections.close().await();
        }
        loops.shutdownGracefully(0, 5, TimeUnit.SECONDS).await();
    }
}
