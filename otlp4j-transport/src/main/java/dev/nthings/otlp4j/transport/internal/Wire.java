package dev.nthings.otlp4j.transport.internal;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.jspecify.annotations.Nullable;

/// Makes single attempts to send an encoded export request to one endpoint over one protocol. Retries,
/// the time budget across attempts, and the lifecycle belong to [OtlpClient].
interface Wire {

    /// Identifies this exporter to the endpoint, as the OTLP specification asks.
    String USER_AGENT = "otlp4j";

    /// How long a connection may go unused. It is closed before the proxies and address translators on
    /// the way forget it, which would lose the next request without an error.
    Duration IDLE_LIMIT = Duration.ofSeconds(30);

    /// An export request that every attempt sends unchanged.
    ///
    /// @param codec      the codec of the request's signal, which also reads the response
    /// @param body       the encoded, and when configured compressed, request message
    /// @param headers    the request headers by lower-case name
    /// @param provenance the exporter and signal the result is attributed to
    record Request(SignalCodec<?, ?, ?> codec, byte[] body, Map<String, List<String>> headers,
            Provenance provenance) {

        SignalDescriptor<?> signal() {
            return codec.descriptor();
        }

        /// Reads the encoded response of an endpoint that took the request.
        DeliveryResult resultOf(byte[] response) throws InvalidProtocolBufferException {
            return resultOf(codec, response);
        }

        private <RESP extends MessageLite> DeliveryResult resultOf(SignalCodec<?, ?, RESP> codec, byte[] response)
                throws InvalidProtocolBufferException {
            return codec.deliveryResult(codec.parseResponse(response), provenance);
        }
    }

    /// How one attempt ended.
    sealed interface Outcome {

        /// The endpoint took the request, in full or in part.
        record Settled(DeliveryResult result) implements Outcome {}

        /// The endpoint refused the request, or could not be reached.
        ///
        /// @param decision whether another attempt can help
        /// @param message  the explanation
        /// @param cause    the diagnostic cause, or null
        record Failed(RetryRules.Decision decision, String message, @Nullable Throwable cause)
                implements Outcome {}
    }

    /// Makes one attempt.
    ///
    /// @param request the request
    /// @param timeout the time the attempt may take
    /// @return a future that never completes exceptionally; cancelling it aborts the attempt
    /// @throws IllegalArgumentException when a header cannot be sent over this protocol
    CompletableFuture<Outcome> send(Request request, Duration timeout);

    /// Closes the connections within `budget` and aborts the attempts still in flight.
    void close(TimeBudget budget) throws InterruptedException;
}
