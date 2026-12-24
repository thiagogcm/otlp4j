package dev.nthings.otlp4j.transport.internal.server;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.codec.ExportResponses;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.transport.internal.protocol.Interruption;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Serves the export requests of one signal, whichever protocol carried them: it admits, decodes and dispatches
/// each, and tells the protocol what to [reply][Reply]. In between, the protocol receives the body with the permit.
final class ExportEndpoint<T extends SignalData> {

    private static final Logger log = LoggerFactory.getLogger(ExportEndpoint.class);

    /// What to tell the client.
    sealed interface Reply {

        /// The payload was taken, in full or in part. `response` is the encoded OTLP response.
        record Answered(byte[] response) implements Reply {}

        /// Admission refused the request. `retryAfter` is the wait to ask of the client, or null.
        record AtCapacity(@Nullable Duration retryAfter) implements Reply {}

        /// The body is not an export request.
        record Malformed(String message) implements Reply {}

        /// The graph rejected the whole payload.
        record Refused(DeliveryResult.Rejected rejection) implements Reply {

            /// Whether the content of the request is to blame, so that sending it again cannot help.
            boolean blamesRequest() {
                return !rejection.isRetryable() && rejection.reason() == DeliveryReason.PROTOCOL_TRANSLATION;
            }
        }
    }

    private final ComponentId receiver;
    private final Signal<T> signal;
    private final SignalSource<T> source;
    private final AdmissionControl admission;
    private final Clock clock;
    private final GatewayTracing tracing;
    private final GatewayMetrics.LongCounter malformedRequests;
    private final LogThrottle atCapacity = new LogThrottle();
    private final LogThrottle malformed = new LogThrottle();
    private final LogThrottle refused = new LogThrottle();

    ExportEndpoint(Signal<T> signal, SignalSource<T> source, AdmissionControl admission,
            ComponentContext context) {
        this.receiver = context.id();
        this.signal = signal;
        this.source = source;
        this.admission = admission;
        this.clock = context.clock();
        this.tracing = context.tracing();
        this.malformedRequests = context.metrics().counter("otlp4j.receiver.request.malformed", "{request}",
                "requests a receiver could not decode", GatewayMetrics.attributes(receiver, signal));
    }

    Signal<T> signal() {
        return signal;
    }

    /// Why a request with these headers is refused before its body is read, or null to read it.
    @Nullable String refusal(Map<String, List<String>> headers) {
        return signal == Signal.PROFILES
                ? ProfilesDevelopmentVersion.rejection(
                        headers.getOrDefault(ProfilesDevelopmentVersion.HEADER, List.of()))
                : null;
    }

    /// Admits a request whose body is yet to arrive. The caller has the permit reserve room for the body as it
    /// arrives and is decompressed, and closes the permit once the request is served or given up.
    ///
    /// @throws AtCapacityException when the receiver has no room, as when it runs out of it later. The reply to
    ///                             both is [#atCapacity()]
    AdmissionControl.Permit admit() throws AtCapacityException {
        return admission.admit();
    }

    /// The reply to a request for which the receiver had no room.
    Reply atCapacity() {
        atCapacity.warn(log).log(
                "receiver {} is at capacity with {} requests and {} bytes in flight, and refused a {} request",
                receiver, admission.inFlightRequests(), admission.inFlightBytes(), signal);
        return new Reply.AtCapacity(admission.retryAfter());
    }

    /// The reply to a request whose body could not be read because of `failure`, for example for lack of memory.
    Reply failed(Error failure) {
        return refused(source.rejection(failure));
    }

    /// Serves one admitted request and waits for its result.
    ///
    /// @param headers     the request headers by lower-case name
    /// @param body        the encoded request, already decompressed
    /// @param encoding    the encoding of `body`, which the response uses as well
    /// @param budget      the time the consumer may take
    /// @param abandoned   completes when nobody waits for the reply any more, which interrupts the consumer
    Reply serve(Map<String, List<String>> headers, byte[] body, WireEncoding encoding,
            Duration budget, CompletionStage<?> abandoned) {
        var span = tracing.receive(receiver, signal, headers);
        DeliveryResult result;
        try {
            Payload<T> payload = ExportRequests.decode(signal, body, encoding);
            span.carries(payload, body.length);
            result = dispatch(new ConsumeContext(new ClientMetadata(headers), Deadline.after(budget, clock),
                    span.context().stream().toList()), payload, abandoned);
        } catch (InvalidProtocolBufferException e) {
            malformedRequests.add(1);
            malformed.warn(log).log("receiver {} could not decode a {} request: {}",
                    receiver, signal, e.getMessage());
            var message = "malformed request: " + e.getMessage();
            span.fail(message);
            return new Reply.Malformed(message);
        } catch (InterruptedException | RuntimeException | Error failure) {
            // Not the sender's fault: for example, there was no memory left for the request.
            result = source.rejection(failure);
        }
        span.end(result);
        return reply(result, encoding);
    }

    private DeliveryResult dispatch(ConsumeContext context, Payload<T> payload, CompletionStage<?> abandoned)
            throws InterruptedException {
        try (var interruption = new Interruption()) {
            abandoned.whenComplete((_, _) -> interruption.request());
            return source.dispatch(context, payload);
        }
    }

    private Reply reply(DeliveryResult result, WireEncoding encoding) {
        return result instanceof DeliveryResult.Rejected rejection
                ? refused(rejection)
                : new Reply.Answered(ExportResponses.encode(signal, result, encoding));
    }

    private Reply refused(DeliveryResult.Rejected rejection) {
        // Only the failure of a component is a fault to find, and its stack trace says where.
        refused.warn(log)
                .setCause(rejection.reason() == DeliveryReason.LOCAL_FAILURE ? rejection.cause() : null)
                .log("receiver {} refused a {} request: {}", receiver, signal, rejection.message());
        return new Reply.Refused(rejection);
    }
}
