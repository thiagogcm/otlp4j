package dev.nthings.otlp4j.transport.internal.server;

import com.google.rpc.Status;
import dev.nthings.otlp4j.codec.JsonResponses;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import io.grpc.Status.Code;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import java.time.Duration;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// What to answer an OTLP/HTTP request.
///
/// @param body       encodes the OTLP response, or the [Status] message of an error
/// @param retryAfter the wait to ask of the client, or null for none
record HttpAnswer(HttpResponseStatus status, Function<WireEncoding, byte[]> body, @Nullable Duration retryAfter) {

    private static final Logger log = LoggerFactory.getLogger(HttpAnswer.class);

    static HttpAnswer error(HttpResponseStatus status, String message) {
        return error(status, message, null);
    }

    /// The answer to what is not HTTP.
    static HttpAnswer malformed(Throwable cause) {
        return error(HttpResponseStatus.BAD_REQUEST, "malformed HTTP request: " + cause.getMessage());
    }

    static HttpAnswer of(Reply reply) {
        return switch (reply) {
            case Reply.Answered(var response) -> new HttpAnswer(HttpResponseStatus.OK, _ -> response, null);
            case Reply.AtCapacity(var retryAfter) ->
                error(HttpResponseStatus.TOO_MANY_REQUESTS, "receiver at capacity", retryAfter);
            case Reply.Malformed(var message) -> error(HttpResponseStatus.BAD_REQUEST, message);
            case Reply.Refused refused ->
                error(status(refused), refused.rejection().message(), refused.rejection().retryAfter());
        };
    }

    private static HttpResponseStatus status(Reply.Refused refused) {
        if (refused.rejection().isRetryable()) {
            return HttpResponseStatus.SERVICE_UNAVAILABLE;
        }
        return refused.blamesRequest() ? HttpResponseStatus.BAD_REQUEST : HttpResponseStatus.INTERNAL_SERVER_ERROR;
    }

    private static HttpAnswer error(HttpResponseStatus status, String message, @Nullable Duration retryAfter) {
        log.debug("answering an OTLP/HTTP request with {}: {}", status, message);
        var code = switch (status.code()) {
            case 400, 415 -> Code.INVALID_ARGUMENT;
            case 413, 429 -> Code.RESOURCE_EXHAUSTED;
            case 500 -> Code.INTERNAL;
            case 503 -> Code.UNAVAILABLE;
            default -> Code.UNKNOWN;
        };
        return new HttpAnswer(status, encoding -> switch (encoding) {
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
            // Rounded up, since 0 asks the client to retry at once.
            headers.set(HttpHeaderNames.RETRY_AFTER,
                    Math.max(1, Math.ceilDiv(retryAfter.toNanos(), Duration.ofSeconds(1).toNanos())));
        }
        if (HttpResponseStatus.METHOD_NOT_ALLOWED.equals(status)) {
            headers.set(HttpHeaderNames.ALLOW, HttpMethod.POST);
        }
        HttpUtil.setKeepAlive(response, keepAlive);
        return response;
    }
}
