package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import io.netty.buffer.ByteBufUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.QueryStringDecoder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;
import org.jspecify.annotations.Nullable;

/// Reads OTLP/HTTP requests: which endpoint serves one, or why none does, and what is in its body.
final class HttpExports {

    /// A request as it goes to an endpoint, or the answer that refuses it.
    sealed interface Opened {

        record Refused(HttpAnswer answer) implements Opened {}

        /// @param headers the request headers by lower-case name
        /// @param body    the body as it was received, perhaps compressed
        record Export(ExportEndpoint<?> endpoint, Map<String, List<String>> headers, byte[] body)
                implements Opened {}
    }

    private final ReceiverSettings settings;
    private final Map<String, ExportEndpoint<?>> byPath;

    HttpExports(ReceiverSettings settings, List<ExportEndpoint<?>> endpoints) {
        this.settings = settings;
        this.byPath = endpoints.stream()
                .collect(Collectors.toMap(endpoint -> OtlpHttpPaths.of(endpoint.signal()), Function.identity()));
    }

    /// Copies what an endpoint needs out of `request`, so that the request can be released.
    Opened open(FullHttpRequest request) {
        var path = new QueryStringDecoder(request.uri()).rawPath();
        var endpoint = byPath.get(path);
        if (endpoint == null) {
            return refused(HttpResponseStatus.NOT_FOUND, "no OTLP signal at " + path);
        }
        if (!HttpMethod.POST.equals(request.method())) {
            return refused(HttpResponseStatus.METHOD_NOT_ALLOWED, "OTLP/HTTP requests use POST");
        }
        if (encoding(request) == null) {
            return refused(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE,
                    "unsupported Content-Type '" + HttpUtil.getMimeType(request) + "'; this receiver accepts "
                            + OtlpHttpPaths.contentType(WireEncoding.PROTOBUF) + " and "
                            + OtlpHttpPaths.contentType(WireEncoding.JSON));
        }
        var headers = headers(request);
        var refusal = endpoint.refusal(headers);
        return refusal != null
                ? refused(HttpResponseStatus.BAD_REQUEST, refusal)
                : new Opened.Export(endpoint, headers, ByteBufUtil.getBytes(request.content()));
    }

    /// Inflates the body when it is compressed, as far as the receiver has room, and has the endpoint serve it.
    ///
    /// @param abandoned completes when nobody waits for the answer any more
    HttpAnswer run(Opened.Export export, WireEncoding encoding, CompletionStage<?> abandoned) {
        var endpoint = export.endpoint();
        try (var permit = endpoint.admit()) {
            var body = export.body();
            if (isGzip(export.headers())) {
                var max = settings.maxRequestBytes();
                try (var inflated = permit.reserving(new GZIPInputStream(new ByteArrayInputStream(body)))) {
                    body = inflated.readNBytes(max);
                    if (inflated.read() != -1) {
                        return tooLarge();
                    }
                }
            } else {
                permit.reserve(body.length);
            }
            return HttpAnswer.of(
                    endpoint.serve(export.headers(), body, encoding, settings.requestTimeout(), abandoned));
        } catch (AtCapacityException e) {
            return HttpAnswer.of(endpoint.atCapacity());
        } catch (IOException e) {
            return HttpAnswer.error(
                    HttpResponseStatus.BAD_REQUEST, "could not read the request body: " + e.getMessage());
        }
    }

    HttpAnswer tooLarge() {
        return HttpAnswer.error(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE,
                "the request body exceeds " + settings.maxRequestBytes() + " bytes");
    }

    /// The encoding to answer the request in, also when it is refused for its own.
    static WireEncoding answerEncoding(HttpMessage request) {
        return encoding(request) == WireEncoding.JSON ? WireEncoding.JSON : WireEncoding.PROTOBUF;
    }

    /// The encoding of the request's body, or null when it is none that OTLP/HTTP has. Some clients leave
    /// the content type of binary protobuf out.
    private static @Nullable WireEncoding encoding(HttpMessage request) {
        var contentType = HttpUtil.getMimeType(request);
        return contentType == null ? WireEncoding.PROTOBUF : OtlpHttpPaths.encoding(contentType);
    }

    private static boolean isGzip(Map<String, List<String>> headers) {
        return headers.getOrDefault("content-encoding", List.of()).stream()
                .anyMatch(encoding -> encoding.toLowerCase(Locale.ROOT).contains("gzip"));
    }

    private static Map<String, List<String>> headers(FullHttpRequest request) {
        var headers = new HashMap<String, List<String>>();
        for (var header : request.headers()) {
            headers.computeIfAbsent(header.getKey().toLowerCase(Locale.ROOT), _ -> new ArrayList<>())
                    .add(header.getValue());
        }
        return headers;
    }

    private static Opened refused(HttpResponseStatus status, String message) {
        return new Opened.Refused(HttpAnswer.error(status, message));
    }
}
