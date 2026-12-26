package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.server.HttpExports.Opened;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.concurrent.Future;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/// Receives the requests of one connection, whose event loop all of its state belongs to. It passes on an [Arrived]
/// for each request, once the body is there or as soon as the request is refused.
///
/// The rest of a refused body is discarded, not cut off: a client that is still sending would miss the answer and
/// send the same request again.
final class HttpArrivals extends SimpleChannelInboundHandler<HttpObject> {

    /// A request to answer. `keepAlive` tells whether the connection serves others after it, and `encoding` is that
    /// of the answer.
    sealed interface Arrived {

        boolean keepAlive();

        WireEncoding encoding();

        record Refused(boolean keepAlive, WireEncoding encoding, HttpAnswer answer) implements Arrived {}

        /// @param body the body as it was received, perhaps compressed
        record Complete(boolean keepAlive, WireEncoding encoding, Opened.Export export, byte[] body)
                implements Arrived {}
    }

    /// A request whose body is arriving.
    ///
    /// The body is copied out of the network buffers part by part. A small part would otherwise keep a whole buffer
    /// from being used again until the last part is there.
    private static final class Upload {

        private static final byte[] NOTHING = {};

        private final boolean keepAlive;
        private final WireEncoding encoding;
        private final Opened.Export export;
        /// The size of the whole body, or the most it may be when the client does not tell.
        private final int expected;
        private byte[] body = NOTHING;
        private int size;

        Upload(boolean keepAlive, WireEncoding encoding, Opened.Export export, int expected) {
            this.keepAlive = keepAlive;
            this.encoding = encoding;
            this.export = export;
            this.expected = expected;
        }

        boolean fits(ByteBuf part) {
            return part.readableBytes() <= expected - size;
        }

        void add(ByteBuf part) throws AtCapacityException {
            var length = part.readableBytes();
            var total = size + length;
            export.permit().reserveAhead(total, expected);
            if (total > body.length) {
                body = Arrays.copyOf(body, (int) Math.min(expected, Math.max(total, 2L * body.length)));
            }
            part.readBytes(body, size, length);
            size = total;
        }

        Arrived.Complete complete() {
            return new Arrived.Complete(
                    keepAlive, encoding, export, size == body.length ? body : Arrays.copyOf(body, size));
        }
    }

    private final HttpExports exports;
    private final ReceiverSettings settings;
    /// The request that is arriving, unless it has been refused.
    private @Nullable Upload upload;
    /// Runs while a request is arriving, refused or not, and disconnects a client that takes too long to send it.
    private @Nullable Future<?> timer;

    HttpArrivals(HttpExports exports, ReceiverSettings settings) {
        this.exports = exports;
        this.settings = settings;
    }

    /// Whether the client is in the middle of sending a request.
    boolean isArriving() {
        return timer != null;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, HttpObject part) {
        if (part instanceof HttpRequest head) {
            timer = ctx.executor().schedule(
                    () -> ctx.close(), settings.requestTimeout().toNanos(), TimeUnit.NANOSECONDS);
            begin(ctx, head);
        }
        if (part instanceof HttpContent content) {
            if (upload != null) {
                receive(ctx, upload, content);
            }
            if (content instanceof LastHttpContent) {
                end(ctx);
            }
        }
    }

    private void begin(ChannelHandlerContext ctx, HttpRequest head) {
        var bodyEncoding = HttpExports.encoding(head);
        // Also when the request is refused for its encoding.
        var encoding = bodyEncoding == null ? WireEncoding.PROTOBUF : bodyEncoding;
        if (head.decoderResult().isFailure()) {
            refuse(ctx, new Arrived.Refused(false, encoding, HttpAnswer.malformed(head.decoderResult().cause())));
            return;
        }
        var keepAlive = HttpUtil.isKeepAlive(head);
        var awaitsContinue = HttpUtil.is100ContinueExpected(head);
        switch (exports.open(head, bodyEncoding)) {
            // A client that awaits the go-ahead may send the body or not, so nobody could tell what comes next.
            case Opened.Refused(var answer) ->
                refuse(ctx, new Arrived.Refused(keepAlive && !awaitsContinue, encoding, answer));
            case Opened.Export export -> {
                upload = new Upload(
                        keepAlive, encoding, export, HttpUtil.getContentLength(head, settings.maxRequestBytes()));
                if (awaitsContinue) {
                    ctx.writeAndFlush(new DefaultFullHttpResponse(
                            HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE, Unpooled.EMPTY_BUFFER));
                }
            }
        }
    }

    private void receive(ChannelHandlerContext ctx, Upload upload, HttpContent part) {
        if (part.decoderResult().isFailure()) {
            refuse(ctx, new Arrived.Refused(
                    false, upload.encoding, HttpAnswer.malformed(part.decoderResult().cause())));
        } else if (!upload.fits(part.content())) {
            refuse(ctx, upload, exports.tooLarge());
        } else {
            var endpoint = upload.export.endpoint();
            try {
                upload.add(part.content());
            } catch (AtCapacityException e) {
                refuse(ctx, upload, HttpAnswer.of(endpoint.atCapacity()));
            } catch (Error failure) {
                refuse(ctx, upload, HttpAnswer.of(endpoint.failed(failure)));
            }
        }
    }

    private void refuse(ChannelHandlerContext ctx, Upload upload, HttpAnswer answer) {
        refuse(ctx, new Arrived.Refused(upload.keepAlive, upload.encoding, answer));
    }

    private void refuse(ChannelHandlerContext ctx, Arrived.Refused refused) {
        giveUp();
        ctx.fireChannelRead(refused);
    }

    private void end(ChannelHandlerContext ctx) {
        stopTimer();
        if (upload != null) {
            var complete = upload.complete();
            upload = null;
            ctx.fireChannelRead(complete);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        stopTimer();
        giveUp();
        ctx.fireChannelInactive();
    }

    private void stopTimer() {
        if (timer != null) {
            timer.cancel(false);
            timer = null;
        }
    }

    private void giveUp() {
        if (upload != null) {
            upload.export.permit().close();
            upload = null;
        }
    }
}
