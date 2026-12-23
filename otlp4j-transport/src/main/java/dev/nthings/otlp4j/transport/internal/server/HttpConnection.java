package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.internal.server.HttpExports.Opened;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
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

    /// Tells a connection that the server is draining.
    private enum Drain { INSTANCE }

    /// Stands in for a request whose body exceeds the limit. The rest of that body is discarded, not
    /// cut off: a client that is still sending would miss the answer and send the same request again.
    private record Oversized(boolean keepAlive, WireEncoding encoding) {}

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

    private final HttpExports exports;
    private final Duration limit;
    private final BooleanSupplier draining;
    private final Queue<Object> waiting = new ArrayDeque<>();
    private @Nullable Exchange current;
    private boolean arriving;
    private boolean closing;

    private HttpConnection(HttpExports exports, Duration limit, BooleanSupplier draining) {
        this.exports = exports;
        this.limit = limit;
        this.draining = draining;
    }

    /// Makes `channel` serve HTTP requests.
    ///
    /// @param draining whether the server takes no more requests
    static void open(Channel channel, HttpExports exports, OtlpReceiverConfig config, BooleanSupplier draining) {
        var connection = new HttpConnection(exports, config.maxClientTimeout(), draining);
        channel.pipeline().addLast(
                new HttpServerCodec(),
                connection.new Arrival(),
                new Aggregator(config.maxInboundMessageSizeBytes()),
                new IdleStateHandler(0, 0, IDLE_SECONDS),
                connection);
    }

    /// Has the connection on `channel` close once it has answered the requests that have begun to arrive.
    static void drain(Channel channel) {
        channel.pipeline().fireUserEventTriggered(Drain.INSTANCE);
    }

    /// Follows a request from its first byte to its last, and closes the connection of a client that
    /// takes too long to send one.
    private final class Arrival extends ChannelInboundHandlerAdapter {

        private @Nullable Future<?> timer;

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object message) {
            if (message instanceof HttpRequest) {
                // The one before never arrives in full when it was refused at its `Expect` header.
                arrived();
                arriving = true;
                timer = ctx.executor().schedule(() -> ctx.close(), limit.toNanos(), TimeUnit.NANOSECONDS);
            }
            if (message instanceof LastHttpContent) {
                arrived();
            }
            ctx.fireChannelRead(message);
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            arrived();
            ctx.fireChannelInactive();
        }

        private void arrived() {
            arriving = false;
            if (timer != null) {
                timer.cancel(false);
                timer = null;
            }
        }
    }

    /// Collects the body of each request, and hands an oversized one on to be answered in its turn.
    private static final class Aggregator extends HttpObjectAggregator {

        Aggregator(int maxBytes) {
            super(maxBytes);
        }

        @Override
        protected void handleOversizedMessage(ChannelHandlerContext ctx, HttpMessage oversized) {
            ctx.fireChannelRead(
                    new Oversized(HttpUtil.isKeepAlive(oversized), HttpExports.answerEncoding(oversized)));
        }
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
        waiting.add(message);
        serveWaiting(ctx);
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
            var message = waiting.remove();
            try {
                serve(ctx, message);
            } finally {
                ReferenceCountUtil.release(message);
            }
        }
        ctx.channel().config().setAutoRead(waiting.isEmpty() && ctx.channel().isWritable());
    }

    private void serve(ChannelHandlerContext ctx, Object message) {
        switch (message) {
            case Oversized(var keepAlive, var encoding) -> {
                current = new Exchange(keepAlive, encoding);
                respond(ctx, current, exports.tooLarge());
            }
            // What follows a broken request on the connection cannot be made out.
            case FullHttpRequest broken when broken.decoderResult().isFailure() -> {
                current = new Exchange(false, HttpExports.answerEncoding(broken));
                respond(ctx, current, HttpAnswer.error(HttpResponseStatus.BAD_REQUEST,
                        "malformed HTTP request: " + broken.decoderResult().cause().getMessage()));
            }
            case FullHttpRequest request -> {
                current = new Exchange(HttpUtil.isKeepAlive(request), HttpExports.answerEncoding(request));
                switch (exports.open(request)) {
                    case Opened.Refused(var answer) -> respond(ctx, current, answer);
                    case Opened.Export export -> run(ctx, current, export);
                }
            }
            default -> throw new IllegalStateException("unexpected message: " + message);
        }
    }

    private void run(ChannelHandlerContext ctx, Exchange exchange, Opened.Export export) {
        exchange.timer = ctx.executor().schedule(() -> {
            exchange.abandoned.complete(null);
            finish(ctx, exchange, HttpAnswer.error(
                    HttpResponseStatus.SERVICE_UNAVAILABLE, "the request took longer than " + limit));
        }, limit.toNanos(), TimeUnit.NANOSECONDS);
        Thread.ofVirtual().name("otlp-http-request").start(() ->
                exports.run(export, exchange.encoding, exchange.abandoned)
                        .thenAcceptAsync(answer -> finish(ctx, exchange, answer), ctx.executor()));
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
        var idle = event instanceof IdleStateEvent || event == Drain.INSTANCE && !arriving;
        if (idle && current == null) {
            ctx.close();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        closing = true;
        if (current != null) {
            current.end();
            current.abandoned.complete(null);
            current = null;
        }
        waiting.forEach(ReferenceCountUtil::release);
        waiting.clear();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("closing an OTLP/HTTP connection", cause);
        ctx.close();
    }
}

