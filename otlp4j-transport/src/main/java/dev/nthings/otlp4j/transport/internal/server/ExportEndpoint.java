package dev.nthings.otlp4j.transport.internal.server;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.codec.ExportResponses;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.RequestContext;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Serves the export requests of one signal, whichever protocol carried them: it admits, decodes and dispatches
/// each, and tells the protocol what to [reply][Reply].
final class ExportEndpoint<T> {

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

    private final SignalDescriptor<T> signal;
    private final SignalSource<T> source;
    private final AdmissionControl admission;
    private final Clock clock;
    private final GatewayTracing tracing;
    private final GatewayMetrics.LongCounter malformedRequests;
    private final LogThrottle atCapacity = new LogThrottle();
    private final LogThrottle malformed = new LogThrottle();
    private final LogThrottle refused = new LogThrottle();

    ExportEndpoint(SignalDescriptor<T> signal, SignalSource<T> source, AdmissionControl admission,
            ComponentContext context) {
        this.signal = signal;
        this.source = source;
        this.admission = admission;
        this.clock = context.clock();
        this.tracing = context.tracing();
        this.malformedRequests = context.metrics().counter("otlp4j.receiver.request.malformed", "{request}",
                "requests a receiver could not decode", GatewayMetrics.attributes(source.receiver(), signal));
    }

    SignalDescriptor<T> signal() {
        return signal;
    }

    /// Why a request with these headers is refused before its body is read, or null to read it.
    @Nullable String refusal(Map<String, List<String>> headers) {
        return signal == SignalDescriptor.PROFILES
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
    /// @param cancelledBy completes when nobody waits for the reply any more
    /// @return the reply, never an exceptional stage
    CompletionStage<Reply> serve(Map<String, List<String>> headers, byte[] body, WireEncoding encoding,
            Duration budget, CompletionStage<?> cancelledBy) {
        var permit = admission.tryAcquire(body.length);
        if (permit == null) {
            atCapacity.warn(log).log(
                    "receiver {} is at capacity with {} requests and {} bytes in flight, and refused a {} request",
                    source.receiver(), admission.inFlightRequests(), admission.inFlightBytes(), signal);
            return CompletableFuture.completedStage(new Reply.AtCapacity(admission.retryAfter()));
        }
        var span = tracing.receive(source.receiver(), signal, headers);
        Payload<T> payload;
        try {
            payload = ExportRequests.decode(signal, body, encoding);
            span.carries(payload, body.length);
        } catch (InvalidProtocolBufferException e) {
            permit.close();
            malformedRequests.add(1);
            malformed.warn(log).log("receiver {} could not decode a {} request: {}",
                    source.receiver(), signal, e.getMessage());
            var message = "malformed request: " + e.getMessage();
            span.fail(message);
            return CompletableFuture.completedStage(new Reply.Malformed(message));
        } catch (RuntimeException | Error failure) {
            // Not the sender's fault: for example, there was no memory left for the request.
            permit.close();
            var rejection = source.rejection(failure);
            span.end(rejection);
            return CompletableFuture.completedStage(reply(rejection, encoding));
        }
        var context = RequestContext.open(new ClientMetadata(headers), Deadline.after(budget, clock), clock,
                cancelledBy, span.context().stream().toList());
        CompletionStage<DeliveryResult> dispatched;
        try {
            dispatched = source.dispatch(context, payload);
        } catch (Throwable failure) {
            dispatched = CompletableFuture.failedStage(failure);
        }
        return dispatched.handle((delivered, failure) -> {
            context.close();
            permit.close();
            var result = failure == null ? delivered : source.rejection(failure);
            span.end(result);
            return reply(result, encoding);
        });
    }

    private Reply reply(DeliveryResult result, WireEncoding encoding) {
        if (result instanceof DeliveryResult.Rejected rejection) {
            // Only the failure of a component is a fault to find, and its stack trace says where.
            refused.warn(log)
                    .setCause(rejection.reason() == DeliveryReason.LOCAL_FAILURE ? rejection.cause() : null)
                    .log("receiver {} refused a {} request: {}", source.receiver(), signal, rejection.message());
            return new Reply.Refused(rejection);
        }
        return new Reply.Answered(ExportResponses.encode(signal, result, encoding));
    }
}
