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
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

/// [Downstream#of] turns every way a consumer can misbehave into a result that says whether to retry, and lets a
/// cancellation through.
class GuardedConsumerTest {

    private final Payload<TracesData> payload = Payload.of(new TracesData(List.of()));

    private DeliveryResult.Rejected rejectionOf(SignalConsumer<TracesData> delegate) throws InterruptedException {
        var result = Downstream.of(delegate, "exporter otlp").consume(ConsumeContext.defaults(), payload);
        assertThat(result).isInstanceOf(DeliveryResult.Rejected.class);
        return (DeliveryResult.Rejected) result;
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
        // As a consumer that joins the future of an asynchronous client sees it.
        var timeout = rejectionOf((context, data) -> {
            throw new CompletionException(new TimeoutException("slow"));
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
}
