package dev.nthings.otlp4j.core.consumer;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.TracesData;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

/// [SignalConsumer#guarded] turns every way a component can misbehave into a delivery result
/// attributed to that component, and leaves a fatal error fatal.
class GuardedConsumerTest {

    private static final Provenance GUARD =
            new Provenance(ComponentId.parse("otlpexp"), ComponentKind.EXPORTER, TRACES);
    private static final Provenance INNER =
            new Provenance(ComponentId.parse("inner"), ComponentKind.EXPORTER, TRACES);

    private final Payload<TracesData> payload = Payload.of(TRACES, new TracesData(List.of()));

    private DeliveryResult deliver(SignalConsumer<TracesData> delegate) {
        return SignalConsumer.guarded(delegate, GUARD)
                .consume(ConsumeContext.defaults(), payload)
                .toCompletableFuture()
                .join();
    }

    private DeliveryResult.Rejected rejectionOf(SignalConsumer<TracesData> delegate) {
        var result = deliver(delegate);
        assertThat(result).isInstanceOf(DeliveryResult.Rejected.class);
        assertThat(result.provenance()).isEqualTo(GUARD);
        return (DeliveryResult.Rejected) result;
    }

    @Test
    void passesTheDelegatesOwnResultThroughUnchanged() {
        var rejection = DeliveryResult.permanent("refused", INNER);

        assertThat(deliver((context, data) -> DeliveryResult.acceptedStage(INNER)))
                .isEqualTo(DeliveryResult.accepted(INNER));
        assertThat(deliver((context, data) -> CompletableFuture.completedFuture(rejection))).isSameAs(rejection);
    }

    @Test
    void aSynchronousThrowAndAFailedStageBecomeRetryableRejections() {
        var thrown = rejectionOf((context, data) -> {
            throw new IllegalStateException("boom");
        });
        var failed = rejectionOf(
                (context, data) -> CompletableFuture.failedFuture(new IllegalStateException("late")));

        assertThat(thrown.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(thrown.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
        assertThat(thrown.message()).contains("boom");
        assertThat(failed.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(failed.message()).contains("late");
    }

    @Test
    void anUndecodablePayloadIsPermanentAndATimeoutIsARetryableTimeout() {
        var undecodable = rejectionOf((context, data) -> CompletableFuture.failedFuture(
                new CompletionException(new UndecodablePayloadException("bad", new IllegalStateException()))));
        var timeout = rejectionOf((context, data) -> CompletableFuture.failedFuture(new TimeoutException("slow")));

        assertThat(undecodable.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(undecodable.reason()).isEqualTo(DeliveryReason.PROTOCOL_TRANSLATION);
        assertThat(timeout.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(timeout.reason()).isEqualTo(DeliveryReason.TIMEOUT);
    }

    @Test
    void aNullStageAndANullResultArePermanentDefects() {
        assertThat(rejectionOf((context, data) -> null).disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(rejectionOf((context, data) -> CompletableFuture.completedFuture(null)).disposition())
                .isEqualTo(Disposition.PERMANENT);
    }

    @Test
    void aFatalErrorIsNotConvertedIntoAResult() {
        var fatal = new StackOverflowError("fatal");
        SignalConsumer<TracesData> failing = (context, data) -> {
            throw fatal;
        };
        var guarded = SignalConsumer.guarded(failing, GUARD);

        assertThatThrownBy(() -> guarded.consume(ConsumeContext.defaults(), payload)).isSameAs(fatal);
    }
}
