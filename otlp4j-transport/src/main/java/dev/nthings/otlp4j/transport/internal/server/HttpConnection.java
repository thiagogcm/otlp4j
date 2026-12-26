package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.server.HttpArrivals.Arrived;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.HttpDecoderConfig;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.Future;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// One HTTP/1.1 connection. It answers its requests one at a time and in order, as the protocol requires.
/// All of its state belongs to the connection's event loop, while the requests run on virtual threads.
final class HttpConnection extends ChannelInboundHandlerAdapter {

    private static final Logger log = LoggerFactory.getLogger(HttpConnection.class);

    /// How long a connection may stay open without traffic. Longer than the exporter keeps one, so that an
    /// otlp4j client never sends on a connection that is being closed.
    private static final int IDLE_SECONDS = 60;

    /// Passes a body on in parts as large as they arrive, instead of cutting them into parts of 8 KiB.
    private static final HttpDecoderConfig DECODING = new HttpDecoderConfig().setMaxChunkSize(64 * 1024);

    /// Tells a connection that the server is draining.
    private enum Drain { INSTANCE }

    /// One request, from the moment it is served until it is answered.
    private static final class Exchange {

        private final boolean keepAlive;

        /// The encoding of the answer.
        private final WireEncoding encoding;

        /// Completes when nobody waits for the answer any more.
        private final CompletableFuture<Void> abandoned = new CompletableFuture<>();

        private @Nullable Future<?> timer;

        Exchange(boolean keepAlive, WireEncoding encoding) {
            this.keepAlive = keepAlive;
            this.encoding = encoding;
        }

        void end() {
            if (timer != null) {
                timer.cancel(false);
            }
        }
    }

    private final HttpArrivals arrivals;
    private final HttpExports exports;
    private final Duration limit;
    private final BooleanSupplier draining;
    private final Queue<Arrived> waiting = new ArrayDeque<>();
    private @Nullable Exchange current;
    private boolean closing;

    private HttpConnection(HttpArrivals arrivals, HttpExports exports, Duration limit, BooleanSupplier draining) {
        this.arrivals = arrivals;
        this.exports = exports;
        this.limit = limit;
        this.draining = draining;
    }

    /// Makes `channel` serve HTTP requests.
    ///
    /// @param draining whether the server takes no more requests
    static void open(Channel channel, HttpExports exports, ReceiverSettings settings, BooleanSupplier draining) {
        var arrivals = new HttpArrivals(exports, settings);
        channel.pipeline().addLast(
                new HttpServerCodec(DECODING),
                arrivals,
                new IdleStateHandler(0, 0, IDLE_SECONDS),
                new HttpConnection(arrivals, exports, settings.requestTimeout(), draining));
    }

    /// Has the connection on `channel` close once it has answered the requests that have begun to arrive.
    static void drain(Channel channel) {
        channel.pipeline().fireUserEventTriggered(Drain.INSTANCE);
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        // A connection accepted just before the port closed has missed the drain event.
        if (draining.getAsBoolean()) {
            ctx.close();
        }
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object message) {
        waiting.add((Arrived) message);
        serveWaiting(ctx);
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        // The rest of a refused request may have come in after the drain event.
        if (draining.getAsBoolean() && !closing && isIdle()) {
            ctx.close();
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        serveWaiting(ctx);
    }

    /// Serves the next request, unless one is still being served or the client does not read its
    /// answers. Reading goes on while a request is served, because that is how a client that goes
    /// away is noticed, and stops once another request waits.
    private void serveWaiting(ChannelHandlerContext ctx) {
        while (current == null && !closing && !waiting.isEmpty() && ctx.channel().isWritable()) {
            var request = waiting.remove();
            current = new Exchange(request.keepAlive(), request.encoding());
            switch (request) {
                case Arrived.Refused refused -> respond(ctx, current, refused.answer());
                case Arrived.Complete complete -> run(ctx, current, complete);
            }
        }
        ctx.channel().config().setAutoRead(waiting.isEmpty() && ctx.channel().isWritable());
    }

    private void run(ChannelHandlerContext ctx, Exchange exchange, Arrived.Complete request) {
        exchange.timer = ctx.executor().schedule(() -> {
            exchange.abandoned.complete(null);
            finish(ctx, exchange, HttpAnswer.error(
                    HttpResponseStatus.SERVICE_UNAVAILABLE, "the request took longer than " + limit));
        }, limit.toNanos(), TimeUnit.NANOSECONDS);
        Thread.ofVirtual().name("otlp-http-request").start(() -> {
            var answer = exports.run(request.export(), request.body(), exchange.encoding, exchange.abandoned);
            ctx.executor().execute(() -> finish(ctx, exchange, answer));
        });
    }

    private void finish(ChannelHandlerContext ctx, Exchange exchange, HttpAnswer answer) {
        // Late when the time limit has answered the request already or the client has gone away.
        if (exchange == current) {
            respond(ctx, exchange, answer);
            serveWaiting(ctx);
        }
    }

    private void respond(ChannelHandlerContext ctx, Exchange exchange, HttpAnswer answer) {
        exchange.end();
        current = null;
        closing = !exchange.keepAlive || draining.getAsBoolean();
        var written = ctx.writeAndFlush(answer.response(exchange.encoding, !closing));
        if (closing) {
            written.addListener(ChannelFutureListener.CLOSE);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
        if ((event instanceof IdleStateEvent || event == Drain.INSTANCE) && isIdle()) {
            ctx.close();
        }
    }

    /// Whether no request is arriving or being served. One that waits for its turn follows one that is served.
    private boolean isIdle() {
        return current == null && !arrivals.isArriving();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        closing = true;
        if (current != null) {
            current.end();
            current.abandoned.complete(null);
            current = null;
        }
        for (var request : waiting) {
            if (request instanceof Arrived.Complete complete) {
                complete.export().permit().close();
            }
        }
        waiting.clear();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("closing an OTLP/HTTP connection", cause);
        ctx.close();
    }
}

