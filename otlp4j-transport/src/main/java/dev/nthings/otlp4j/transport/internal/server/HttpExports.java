package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.protocol.GzipDecoder;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/// Reads OTLP/HTTP requests: which endpoint serves one, or why none does, and what is in its body.
final class HttpExports {

    /// A request that an endpoint admitted, or the answer that refuses it.
    sealed interface Opened {

        record Refused(HttpAnswer answer) implements Opened {}

        /// @param headers the request headers by lower-case name
        /// @param permit  reserves room for the body, and is closed once the request is served or given up
        record Export(ExportEndpoint<?> endpoint, Map<String, List<String>> headers, AdmissionControl.Permit permit)
                implements Opened {}
    }

    private final ReceiverSettings settings;
    private final Map<String, ExportEndpoint<?>> byPath;

    HttpExports(ReceiverSettings settings, List<ExportEndpoint<?>> endpoints) {
        this.settings = settings;
        this.byPath = endpoints.stream()
                .collect(Collectors.toMap(endpoint -> OtlpHttpPaths.of(endpoint.signal()), Function.identity()));
    }

    /// Finds the endpoint for a request whose body is yet to arrive, and has it admit the request.
    ///
    /// @param encoding what [#encoding] found in the request
    Opened open(HttpRequest request, @Nullable WireEncoding encoding) {
        var path = path(request.uri());
        var endpoint = byPath.get(path);
        if (endpoint == null) {
            return refused(HttpResponseStatus.NOT_FOUND, "no OTLP signal at " + path);
        }
        if (!HttpMethod.POST.equals(request.method())) {
            return refused(HttpResponseStatus.METHOD_NOT_ALLOWED, "OTLP/HTTP requests use POST");
        }
        if (encoding == null) {
            return refused(HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE,
                    "unsupported Content-Type '" + HttpUtil.getMimeType(request) + "'; this receiver accepts "
                            + OtlpHttpPaths.contentType(WireEncoding.PROTOBUF) + " and "
                            + OtlpHttpPaths.contentType(WireEncoding.JSON));
        }
        var headers = headers(request);
        var refusal = endpoint.refusal(headers);
        if (refusal != null) {
            return refused(HttpResponseStatus.BAD_REQUEST, refusal);
        }
        if (HttpUtil.getContentLength(request, 0L) > settings.maxRequestBytes()) {
            return new Opened.Refused(tooLarge());
        }
        try {
            return new Opened.Export(endpoint, headers, endpoint.admit());
        } catch (AtCapacityException e) {
            return new Opened.Refused(HttpAnswer.of(endpoint.atCapacity()));
        }
    }

    /// Inflates the body when it is compressed, as far as the receiver has room, and has the endpoint serve it.
    ///
    /// @param received  the body as it was received
    /// @param abandoned completes when nobody waits for the answer any more
    HttpAnswer run(Opened.Export export, byte[] received, WireEncoding encoding, CompletionStage<?> abandoned) {
        var endpoint = export.endpoint();
        try (var permit = export.permit()) {
            var body = isGzip(export.headers()) ? decompressed(received, permit) : received;
            return HttpAnswer.of(
                    endpoint.serve(export.headers(), body, encoding, settings.requestTimeout(), abandoned));
        } catch (AtCapacityException e) {
            return HttpAnswer.of(endpoint.atCapacity());
        } catch (BodyReader.TooLargeException e) {
            return tooLarge();
        } catch (IOException e) {
            return HttpAnswer.error(
                    HttpResponseStatus.BAD_REQUEST, "could not read the request body: " + e.getMessage());
        } catch (Error failure) {
            return HttpAnswer.of(endpoint.failed(failure));
        }
    }

    /// Caps the initial array that an untrusted gzip trailer may ask for, so a small request with a forged trailer
    /// cannot reserve and allocate tens of MiB before anything has decompressed. Real telemetry compresses well below
    /// this ratio and still allocates once.
    private static final int INITIAL_HINT_RATIO = 32;
    private static final long INITIAL_HINT_FLOOR = 256 * 1024L;

    private byte[] decompressed(byte[] received, AdmissionControl.Permit permit) throws IOException {
        var hint = Math.min(GzipDecoder.statedSize(received),
                Math.max(INITIAL_HINT_FLOOR, (long) received.length * INITIAL_HINT_RATIO));
        try (var decoder = new GzipDecoder(new ByteArrayInputStream(received))) {
            return BodyReader.read(decoder, permit, hint, settings.maxRequestBytes());
        }
    }

    HttpAnswer tooLarge() {
        return HttpAnswer.error(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE,
                "the request body exceeds " + settings.maxRequestBytes() + " bytes");
    }

    /// The encoding of the request's body, or null when it is none that OTLP/HTTP has. Some clients leave
    /// the content type of binary protobuf out.
    static @Nullable WireEncoding encoding(HttpMessage request) {
        var contentType = HttpUtil.getMimeType(request);
        return contentType == null ? WireEncoding.PROTOBUF : OtlpHttpPaths.encoding(contentType);
    }

    private static boolean isGzip(Map<String, List<String>> headers) {
        for (var encoding : headers.getOrDefault("content-encoding", List.of())) {
            if (encoding.toLowerCase(Locale.ROOT).contains("gzip")) {
                return true;
            }
        }
        return false;
    }

    /// The target of the request without its query.
    private static String path(String uri) {
        for (var i = 0; i < uri.length(); i++) {
            if (uri.charAt(i) == '?' || uri.charAt(i) == '#') {
                return uri.substring(0, i);
            }
        }
        return uri;
    }

    private static Map<String, List<String>> headers(HttpRequest request) {
        var headers = new HashMap<String, List<String>>();
        for (var header : request.headers()) {
            // Hardly any header comes twice.
            headers.merge(header.getKey().toLowerCase(Locale.ROOT), List.of(header.getValue()),
                    (values, more) -> Stream.concat(values.stream(), more.stream()).toList());
        }
        return headers;
    }

    private static Opened refused(HttpResponseStatus status, String message) {
        return new Opened.Refused(HttpAnswer.error(status, message));
    }
}
