package dev.nthings.otlp4j.transport.internal.server;

import com.google.rpc.Status;
import dev.nthings.otlp4j.codec.DeliveryResultStatuses;
import dev.nthings.otlp4j.codec.JsonResponses;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import io.grpc.Status.Code;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GlobalEventExecutor;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.zip.GZIPInputStream;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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

    private static final Logger log = LoggerFactory.getLogger(HttpServer.class);

    /// How long a connection may stay open without traffic. Longer than the exporter keeps
    /// one, so that an otlp4j client never sends on a connection that is being closed.
    private static final int IDLE_SECONDS = 60;

    private final OtlpReceiverConfig config;
    private final long timeoutNanos;
    private final @Nullable SslContext tls;
    private final Map<String, ExportEndpoint<?, ?, ?>> routes = new HashMap<>();
    private final ChannelGroup connections = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE, true);
    private volatile boolean draining;
    private @Nullable EventLoopGroup loops;
    private @Nullable Channel listener;

    HttpServer(OtlpReceiverConfig config, List<ExportEndpoint<?, ?, ?>> endpoints) {
        this.config = config;
        this.timeoutNanos = TimeUnit.NANOSECONDS.convert(config.maxClientTimeout());
        this.tls = NettyTls.server(config.tls(), config.clientAuth(), UnaryOperator.identity());
        endpoints.forEach(endpoint -> routes.put(OtlpHttpPaths.of(endpoint.signal()), endpoint));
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
                        var connection = new Connection();
                        channel.pipeline().addLast(
                                new HttpServerCodec(),
                                connection.new Arrival(),
                                new Aggregator(config.maxInboundMessageSizeBytes()),
                                new IdleStateHandler(0, 0, IDLE_SECONDS),
                                connection);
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
        connections.forEach(connection -> connection.pipeline().fireUserEventTriggered(Drain.INSTANCE));
        if (!connections.newCloseFuture().await(limit.toNanos(), TimeUnit.NANOSECONDS)) {
            connections.close().await();
        }
        loops.shutdownGracefully(0, 5, TimeUnit.SECONDS).await();
    }

    /// Tells a connection that the server is draining.
    private enum Drain { INSTANCE }

    /// Stands in for a request whose body exceeds the limit. The rest of that body is discarded, not
    /// cut off: a client that is still sending would miss the answer and send the same request again.
    private record Oversized(boolean keepAlive, WireEncoding encoding) {}

    /// Collects the body of each request, and hands an oversized one on for [Connection] to answer in
    /// its turn.
    private static final class Aggregator extends HttpObjectAggregator {

        Aggregator(int maxBytes) {
            super(maxBytes);
        }

        @Override
        protected void handleOversizedMessage(ChannelHandlerContext ctx, HttpMessage oversized) {
            ctx.fireChannelRead(new Oversized(HttpUtil.isKeepAlive(oversized), answerEncoding(oversized)));
        }
    }

    /// What to answer a request.
    ///
    /// @param body       encodes the OTLP response, or the [Status] message of an error
    /// @param retryAfter the wait to ask of the client, or null for none
    private record Answer(
            HttpResponseStatus status, Function<WireEncoding, byte[]> body, @Nullable Duration retryAfter) {

        static Answer error(HttpResponseStatus status, String message) {
            return error(status, message, null);
        }

        static Answer of(Reply reply) {
            return switch (reply) {
                case Reply.Answered(var response) -> new Answer(HttpResponseStatus.OK, _ -> response, null);
                case Reply.AtCapacity(var retryAfter) ->
                    error(HttpResponseStatus.TOO_MANY_REQUESTS, "receiver at capacity", retryAfter);
                case Reply.Malformed(var message) -> error(HttpResponseStatus.BAD_REQUEST, message);
                case Reply.Refused(var rejection) ->
                    error(HttpResponseStatus.valueOf(DeliveryResultStatuses.httpStatus(rejection)),
                            rejection.message(), rejection.retryAfter());
            };
        }

        private static Answer error(HttpResponseStatus status, String message, @Nullable Duration retryAfter) {
            var code = switch (status.code()) {
                case 400, 415 -> Code.INVALID_ARGUMENT;
                case 413, 429 -> Code.RESOURCE_EXHAUSTED;
                case 500 -> Code.INTERNAL;
                case 503 -> Code.UNAVAILABLE;
                default -> Code.UNKNOWN;
            };
            return new Answer(status, encoding -> switch (encoding) {
                case PROTOBUF -> Status.newBuilder().setCode(code.value()).setMessage(message).build().toByteArray();
                case JSON -> JsonResponses.status(code.value(), message);
            }, retryAfter);
        }

        FullHttpResponse response(WireEncoding encoding, boolean keepAlive) {
            var content = body.apply(encoding);
            var response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(content));
            var headers = response.headers()
                    .set(HttpHeaderNames.CONTENT_TYPE, OtlpHttpPaths.contentType(encoding))
                    .setInt(HttpHeaderNames.CONTENT_LENGTH, content.length);
            if (retryAfter != null) {
                headers.set(HttpHeaderNames.RETRY_AFTER, DeliveryResultStatuses.retryAfterSeconds(retryAfter));
            }
            if (HttpResponseStatus.METHOD_NOT_ALLOWED.equals(status)) {
                headers.set(HttpHeaderNames.ALLOW, HttpMethod.POST);
            }
            HttpUtil.setKeepAlive(response, keepAlive);
            return response;
        }
    }

    /// One request, from the moment it is served until it is answered.
    private static final class Exchange {

        private final boolean keepAlive;

        /// The encoding of the answer.
        private final WireEncoding encoding;

        /// Completes when nobody waits for the answer any more.
        private final CompletableFuture<Void> abandoned = new CompletableFuture<>();

        private @Nullable Future<?> limit;

        Exchange(boolean keepAlive, WireEncoding encoding) {
            this.keepAlive = keepAlive;
            this.encoding = encoding;
        }

        void end() {
            if (limit != null) {
                limit.cancel(false);
            }
        }
    }

    /// One connection. It answers its requests one at a time and in order, as HTTP/1.1 requires. All of
    /// its state belongs to the connection's event loop.
    private final class Connection extends ChannelInboundHandlerAdapter {

        private final Queue<Object> waiting = new ArrayDeque<>();
        private @Nullable Exchange current;
        private boolean arriving;
        private boolean closing;

        /// Follows a request from its first byte to its last, and closes the connection of a client that
        /// takes too long to send one.
        private final class Arrival extends ChannelInboundHandlerAdapter {

            private @Nullable Future<?> limit;

            @Override
            public void channelRead(ChannelHandlerContext ctx, Object message) {
                if (message instanceof HttpRequest) {
                    // The one before never arrives in full when it was refused at its `Expect` header.
                    arrived();
                    arriving = true;
                    limit = ctx.executor().schedule(() -> ctx.close(), timeoutNanos, TimeUnit.NANOSECONDS);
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
                if (limit != null) {
                    limit.cancel(false);
                    limit = null;
                }
            }
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            // A connection accepted just before the port closed has missed the drain event.
            if (draining) {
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
                    respond(ctx, current, tooLarge());
                }
                // What follows a broken request on the connection cannot be made out.
                case FullHttpRequest broken when broken.decoderResult().isFailure() -> {
                    current = new Exchange(false, answerEncoding(broken));
                    respond(ctx, current, Answer.error(HttpResponseStatus.BAD_REQUEST,
                            "malformed HTTP request: " + broken.decoderResult().cause().getMessage()));
                }
                case FullHttpRequest request -> {
                    current = new Exchange(HttpUtil.isKeepAlive(request), answerEncoding(request));
                    serve(ctx, current, request);
                }
                default -> throw new IllegalStateException("unexpected message: " + message);
            }
        }

        private void serve(ChannelHandlerContext ctx, Exchange exchange, FullHttpRequest request) {
            var path = new QueryStringDecoder(request.uri()).rawPath();
            var endpoint = routes.get(path);
            var headers = headers(request);
            var refusal = endpoint == null
                    ? Answer.error(HttpResponseStatus.NOT_FOUND, "no OTLP signal at " + path)
                    : refusal(endpoint, request, headers);
            if (refusal != null) {
                respond(ctx, exchange, refusal);
                return;
            }
            exchange.limit = ctx.executor().schedule(() -> {
                exchange.abandoned.complete(null);
                finish(ctx, exchange, Answer.error(HttpResponseStatus.SERVICE_UNAVAILABLE,
                        "the request took longer than " + config.maxClientTimeout()));
            }, timeoutNanos, TimeUnit.NANOSECONDS);
            var body = ByteBufUtil.getBytes(request.content());
            Thread.ofVirtual().name("otlp-http-request").start(() ->
                    answer(endpoint, headers, body, exchange)
                            .thenAcceptAsync(answer -> finish(ctx, exchange, answer), ctx.executor()));
        }

        private void finish(ChannelHandlerContext ctx, Exchange exchange, Answer answer) {
            // Late when the time limit has answered the request already or the client has gone away.
            if (exchange == current) {
                respond(ctx, exchange, answer);
                serveWaiting(ctx);
            }
        }

        private void respond(ChannelHandlerContext ctx, Exchange exchange, Answer answer) {
            exchange.end();
            current = null;
            closing = !exchange.keepAlive || draining;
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

    /// Why `endpoint` does not read the request, or null when it does.
    private static @Nullable Answer refusal(
            ExportEndpoint<?, ?, ?> endpoint, FullHttpRequest request, Map<String, List<String>> headers) {
        if (!HttpMethod.POST.equals(request.method())) {
            return Answer.error(HttpResponseStatus.METHOD_NOT_ALLOWED, "OTLP/HTTP requests use POST");
        }
        if (encoding(request) == null) {
            return Answer.error(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE,
                    "unsupported Content-Type '" + HttpUtil.getMimeType(request) + "'; this receiver accepts "
                            + OtlpHttpPaths.contentType(WireEncoding.PROTOBUF) + " and "
                            + OtlpHttpPaths.contentType(WireEncoding.JSON));
        }
        var refusal = endpoint.refusal(headers);
        return refusal == null ? null : Answer.error(HttpResponseStatus.BAD_REQUEST, refusal);
    }

    /// The encoding of the request's body, or null when it is none that OTLP/HTTP has. Some clients leave
    /// the content type of binary protobuf out.
    private static @Nullable WireEncoding encoding(HttpMessage request) {
        var contentType = HttpUtil.getMimeType(request);
        return contentType == null ? WireEncoding.PROTOBUF : OtlpHttpPaths.encoding(contentType);
    }

    /// The encoding to answer the request in, also when it is refused for its own.
    private static WireEncoding answerEncoding(HttpMessage request) {
        return encoding(request) == WireEncoding.JSON ? WireEncoding.JSON : WireEncoding.PROTOBUF;
    }

    /// Inflates the body when it is compressed and has `endpoint` serve it.
    private CompletionStage<Answer> answer(ExportEndpoint<?, ?, ?> endpoint, Map<String, List<String>> headers,
            byte[] body, Exchange exchange) {
        var gzip = headers.getOrDefault("content-encoding", List.of()).stream()
                .anyMatch(encoding -> encoding.toLowerCase(Locale.ROOT).contains("gzip"));
        if (gzip) {
            var max = config.maxInboundMessageSizeBytes();
            try (var inflated = new GZIPInputStream(new ByteArrayInputStream(body))) {
                body = inflated.readNBytes(max);
                if (inflated.read() != -1) {
                    return CompletableFuture.completedStage(tooLarge());
                }
            } catch (IOException e) {
                return CompletableFuture.completedStage(Answer.error(
                        HttpResponseStatus.BAD_REQUEST, "could not read the request body: " + e.getMessage()));
            }
        }
        return endpoint.serve(headers, body, exchange.encoding, config.maxClientTimeout(), exchange.abandoned)
                .thenApply(Answer::of);
    }

    private Answer tooLarge() {
        return Answer.error(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE,
                "the request body exceeds " + config.maxInboundMessageSizeBytes() + " bytes");
    }

    private static Map<String, List<String>> headers(FullHttpRequest request) {
        var headers = new HashMap<String, List<String>>();
        for (var header : request.headers()) {
            headers.computeIfAbsent(header.getKey().toLowerCase(Locale.ROOT), _ -> new ArrayList<>())
                    .add(header.getValue());
        }
        return headers;
    }
}
