package dev.nthings.otlp4j.transport.internal;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.RequestContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Serves the export requests of one signal, whichever protocol carried them: admission, decoding, and
/// dispatch under a request context. The outcome is a [Reply], which each protocol renders in its own
/// terms.
///
/// @param <T>    the domain batch type
/// @param <REQ>  the export request message
/// @param <RESP> the export response message
final class ExportEndpoint<T, REQ extends MessageLite, RESP extends MessageLite> {

    private static final Logger log = LoggerFactory.getLogger(ExportEndpoint.class);

    /// What to tell the client.
    sealed interface Reply {

        /// The payload was taken, in full or in part.
        ///
        /// @param response the encoded OTLP response
        record Answered(byte[] response) implements Reply {}

        /// Admission refused the request.
        ///
        /// @param retryAfter the wait to ask of the client, or null for none
        record AtCapacity(@Nullable Duration retryAfter) implements Reply {}

        /// The body is not an export request.
        record Malformed(String message) implements Reply {}

        /// The graph rejected the whole payload.
        record Refused(DeliveryResult.Rejected rejection) implements Reply {}
    }

    private final SignalCodec<T, REQ, RESP> codec;
    private final Provenance provenance;
    private final PayloadDispatch dispatch;
    private final AdmissionControl admission;
    private final Clock clock;

    private ExportEndpoint(SignalCodec<T, REQ, RESP> codec, ComponentId id, PayloadDispatch dispatch,
            AdmissionControl admission, Clock clock) {
        this.codec = codec;
        this.provenance = new Provenance(id, ComponentKind.RECEIVER, codec.descriptor());
        this.dispatch = dispatch;
        this.admission = admission;
        this.clock = clock;
    }

    /// The endpoints of every signal on receiver `id`, sharing one admission control.
    static List<ExportEndpoint<?, ?, ?>> all(
            ComponentId id, PayloadDispatch dispatch, AdmissionControl admission, Clock clock) {
        return SignalCodec.values().stream()
                .<ExportEndpoint<?, ?, ?>>map(codec -> new ExportEndpoint<>(codec, id, dispatch, admission, clock))
                .toList();
    }

    SignalDescriptor<T> signal() {
        return codec.descriptor();
    }

    /// Why a request with these headers is refused before its body is read, or null to read it.
    @Nullable String refusal(Map<String, List<String>> headers) {
        return codec == SignalCodec.PROFILES
                ? ProfilesDevelopmentVersion.rejection(
                        headers.getOrDefault(ProfilesDevelopmentVersion.HEADER, List.of()))
                : null;
    }

    /// Serves one request.
    ///
    /// @param headers     the request headers by lower-case name
    /// @param body        the encoded request, already decompressed
    /// @param encoding    the encoding of `body`, which the response uses as well
    /// @param budget      the time the consumer may take
    /// @param cancelledBy a stage that completes when nobody waits for the reply any more
    /// @return a stage completing with the reply, never exceptionally
    CompletionStage<Reply> serve(Map<String, List<String>> headers, byte[] body, WireEncoding encoding,
            Duration budget, CompletionStage<?> cancelledBy) {
        var permit = admission.tryAcquire(() -> body.length);
        if (permit == null) {
            log.warn("receiver at capacity ({} requests / {} bytes in flight); refusing a {} request",
                    admission.inFlightRequests(), admission.inFlightBytes(), signal().signalName());
            return CompletableFuture.completedStage(new Reply.AtCapacity(admission.retryAfterHint()));
        }
        REQ request;
        try {
            request = codec.parseRequest(body, encoding);
        } catch (InvalidProtocolBufferException e) {
            permit.close();
            return CompletableFuture.completedStage(new Reply.Malformed("malformed request: " + e.getMessage()));
        } catch (RuntimeException | Error failure) {
            // Not the sender's fault: for example, there was no memory left for the request.
            permit.close();
            return CompletableFuture.completedStage(reply(WireFailures.rejection(failure, provenance), encoding));
        }
        var context = RequestContext.open(
                new ClientMetadata(Optional.empty(), headers), Deadline.after(budget, clock), clock, cancelledBy);
        CompletionStage<DeliveryResult> dispatched;
        try {
            dispatched = dispatch.dispatch(context, PayloadWire.proto(codec, request));
        } catch (Throwable failure) {
            dispatched = CompletableFuture.failedStage(failure);
        }
        return dispatched.handle((result, failure) -> {
            context.close();
            permit.close();
            return reply(failure == null ? result : WireFailures.rejection(failure, provenance), encoding);
        });
    }

    private Reply reply(DeliveryResult result, WireEncoding encoding) {
        if (result instanceof DeliveryResult.Rejected rejection) {
            log.warn("the whole {} payload was rejected: {}", signal().signalName(), rejection.message());
            return new Reply.Refused(rejection);
        }
        return new Reply.Answered(codec.encodeResponse(result, encoding));
    }
}
