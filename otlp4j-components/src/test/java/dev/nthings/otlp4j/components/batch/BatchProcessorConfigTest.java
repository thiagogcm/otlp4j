package dev.nthings.otlp4j.components.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.signal.PayloadSizer;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class BatchProcessorConfigTest {

    @Test
    void aHardByteCapNeedsASizerThatCanWeighTheBatchesTheProcessorBuilds() {
        var capped = new BatchPolicy(8192, 0, 4096, Duration.ofSeconds(1), List.of());

        assertThatThrownBy(() -> new BatchProcessorConfig(capped, 1, 1, 1, 1))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sendBatchMaxBytes");
        assertThatThrownBy(() -> new BatchProcessorConfig(capped, 1, 1, 1, 1, 1, PayloadSizer.reported()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sendBatchMaxBytes");

        PayloadSizer total = payload -> 100L * payload.itemCount();
        assertThat(new BatchProcessorConfig(capped, 1, 1, 1, 1, 1, total).sizer()).isSameAs(total);
    }
}
