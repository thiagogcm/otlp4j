package dev.nthings.otlp4j.core.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.TracesData;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

/// [Downstream#of] turns every way a consumer can misbehave into a result that names it, and leaves a fatal
/// error fatal.
class GuardedConsumerTest {

    private final Payload<TracesData> payload = Payload.of(new TracesData(List.of()));

    private DeliveryResult deliver(SignalConsumer<TracesData> delegate) throws InterruptedException {
        return Downstream.of(delegate, "exporter otlp").consume(ConsumeContext.defaults(), payload);
    }

    private DeliveryResult.Rejected rejectionOf(SignalConsumer<TracesData> delegate) throws InterruptedException {
        var result = deliver(delegate);
        assertThat(result).isInstanceOf(DeliveryResult.Rejected.class);
        var rejection = (DeliveryResult.Rejected) result;
        assertThat(rejection.message()).startsWith("exporter otlp ");
        return rejection;
    }

    @Test
    void passesTheDelegatesOwnResultThroughUnchanged() throws InterruptedException {
        var rejection = DeliveryResult.permanent("refused");

        assertThat(deliver((context, data) -> DeliveryResult.accepted()))
                .isEqualTo(DeliveryResult.accepted());
        assertThat(deliver((context, data) -> rejection)).isSameAs(rejection);
    }

    @Test
    void anExceptionBecomesARetryableRejection() throws InterruptedException {
        var thrown = rejectionOf((context, data) -> {
            throw new IOException("boom");
        });

        assertThat(thrown.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(thrown.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
        assertThat(thrown.message()).contains("boom");
    }

    @Test
    void anUndecodablePayloadIsPermanentAndATimeoutIsARetryableTimeout() throws InterruptedException {
        var undecodable = rejectionOf((context, data) -> {
            throw new UndecodablePayloadException("bad", new IllegalStateException());
        });
        var timeout = rejectionOf((context, data) -> {
            throw new TimeoutException("slow");
        });

        assertThat(undecodable.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(undecodable.reason()).isEqualTo(DeliveryReason.PROTOCOL_TRANSLATION);
        assertThat(timeout.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(timeout.reason()).isEqualTo(DeliveryReason.TIMEOUT);
    }

    @Test
    void aNullResultIsAPermanentDefect() throws InterruptedException {
        assertThat(rejectionOf((context, data) -> null).disposition()).isEqualTo(Disposition.PERMANENT);
    }

    @Test
    void anInterruptionIsNotConvertedIntoAResult() {
        var guarded = Downstream.<TracesData>of((context, data) -> {
            throw new InterruptedException();
        }, "exporter otlp");

        assertThatThrownBy(() -> guarded.consume(ConsumeContext.defaults(), payload))
                .isInstanceOf(InterruptedException.class);
    }

    @Test
    void aFatalErrorIsNotConvertedIntoAResult() throws InterruptedException {
        var fatal = new StackOverflowError("fatal");
        SignalConsumer<TracesData> failing = (context, data) -> {
            throw fatal;
        };
        var guarded = Downstream.of(failing, "exporter otlp");

        assertThatThrownBy(() -> guarded.consume(ConsumeContext.defaults(), payload)).isSameAs(fatal);
    }
}
