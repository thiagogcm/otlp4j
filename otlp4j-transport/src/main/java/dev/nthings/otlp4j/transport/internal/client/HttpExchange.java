package dev.nthings.otlp4j.transport.internal.client;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.Status;
import dev.nthings.otlp4j.codec.ExportResponses;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.transport.internal.client.Wire.Outcome;
import dev.nthings.otlp4j.transport.internal.protocol.OtlpHttpPaths;
import io.netty.buffer.ByteBufUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.TooLongHttpContentException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/// One attempt over OTLP/HTTP: the message to send, and what the response to it means.
///
/// @param respectHints whether the retry policy honours the waits a server asks for
/// @param outcome      how the attempt ended, completed once by whichever comes first of the response and a
///                     failed connection, or cancelled by a caller that gives up
record HttpExchange(Wire.Request request, FullHttpRequest message, boolean respectHints,
        CompletableFuture<Outcome> outcome) {

    /// What `response` says about the request.
    Outcome read(FullHttpResponse response) {
        var code = response.status().code();
        var body = ByteBufUtil.getBytes(response.content());
        if (response.status().codeClass() != HttpStatusClass.SUCCESS) {
            return new Outcome.Failed(
                    RetryRules.http(code, response.headers().get(HttpHeaderNames.RETRY_AFTER), respectHints),
                    "OTLP/HTTP export of " + request.signal().name() + " rejected: HTTP " + code + reason(body),
                    null);
        }
        // The status says the endpoint has the data. A body that is no OTLP response adds nothing to it.
        var contentType = HttpUtil.getMimeType(response);
        if (body.length == 0 || contentType == null || OtlpHttpPaths.encoding(contentType) != WireEncoding.PROTOBUF) {
            return new Outcome.Settled(DeliveryResult.accepted());
        }
        try {
            return new Outcome.Settled(ExportResponses.decode(body));
        } catch (InvalidProtocolBufferException e) {
            // The endpoint has the data, so another attempt would only duplicate it.
            return new Outcome.Failed(RetryRules.Decision.PERMANENT,
                    "OTLP/HTTP export returned HTTP " + code + " with an unreadable response: " + e.getMessage(), e);
        }
    }

    /// Ends the attempt because no response could be had.
    void fail(Throwable failure) {
        outcome.complete(failure instanceof TooLongHttpContentException
                ? new Outcome.Failed(RetryRules.Decision.PERMANENT,
                        "OTLP/HTTP export response exceeds the configured maxResponseBytes", failure)
                : new Outcome.Failed(RetryRules.Decision.RETRY,
                        "OTLP/HTTP export failed in transit: " + failure, failure));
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
}
