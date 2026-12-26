package dev.nthings.otlp4j.core.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.Test;

class UninterruptedConsumerTest {

    private static final DeliveryResult ACCEPTED = DeliveryResult.accepted();

    private final Payload<TracesData> payload = Payload.of(new TracesData(List.of()));

    @Test
    void theDelegatesResultAndExceptionReachTheCaller() throws Exception {
        var failure = new IOException("disk full");

        assertThat(SignalConsumer.<TracesData>uninterrupted((_, _) -> ACCEPTED)
                .consume(ConsumeContext.defaults(), payload)).isEqualTo(ACCEPTED);
        assertThatThrownBy(() -> SignalConsumer.<TracesData>uninterrupted((_, _) -> {
            throw failure;
        }).consume(ConsumeContext.defaults(), payload)).isSameAs(failure);
    }
}
