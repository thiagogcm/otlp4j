package dev.nthings.otlp4j.components.memory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class MemoryLimiterConfigTest {

    private static final long MIB = 1024L * 1024L;

    @Test
    void softThresholdIsLimitMinusSpikeAndHardThresholdIsLimit() {
        var config = new MemoryLimiterConfig(Duration.ofSeconds(1), 512 * MIB, 128 * MIB, Duration.ofSeconds(1));
        assertThat(config.softLimitBytes()).isEqualTo(384 * MIB);
        assertThat(config.hardLimitBytes()).isEqualTo(512 * MIB);
    }

    @Test
    void rejectsASpikeNotSmallerThanTheLimit() {
        assertThatThrownBy(() ->
                        new MemoryLimiterConfig(Duration.ofSeconds(1), 512 * MIB, 512 * MIB, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("smaller than limitBytes");
    }
}
