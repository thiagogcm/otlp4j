package dev.nthings.otlp4j.core.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Reject contradictory policy limits, isolate mutable batching metadata, and pace retries.
class PolicyTest {

    @Test
    @DisplayName("backoff rejects a maximum below its initial delay")
    void backoffPolicy() {
        assertThatThrownBy(() -> new BackoffPolicy(Duration.ofSeconds(2), 1.5, 0.5, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("backoff waits grow by the multiplier up to the maximum")
    void backoffDelayGrowsToTheMaximum() {
        var backoff = new BackoffPolicy(Duration.ofMillis(100), 2.0, 0.0, Duration.ofMillis(300));

        assertThat(IntStream.of(1, 2, 3, 5_000).mapToObj(backoff::delay)).containsExactly(
                Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofMillis(300), Duration.ofMillis(300));
    }

    @Test
    @DisplayName("timeout policy rejects a total below its per-attempt bound")
    void timeoutPolicy() {
        assertThatThrownBy(() -> new TimeoutPolicy(Duration.ofSeconds(10), Duration.ofSeconds(5)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("batch policy rejects a cap below its target and defensively copies the metadata keys")
    void batchPolicy() {
        var keys = new ArrayList<>(List.of("x-tenant"));
        var batch = new BatchPolicy(100, 200, Duration.ofSeconds(1), keys);
        keys.add("late");
        assertThat(batch.metadataKeys()).containsExactly("x-tenant");

        assertThatThrownBy(() -> new BatchPolicy(100, 50, Duration.ofSeconds(1), List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("queue policy rejects a capacity no full batch would fit in")
    void queuePolicy() {
        var batch = new BatchPolicy(100, 200, Duration.ofSeconds(1), List.of());
        assertThatThrownBy(() -> new DeliveryQueuePolicy(199, 1, OverflowPolicy.FAIL, batch, null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
