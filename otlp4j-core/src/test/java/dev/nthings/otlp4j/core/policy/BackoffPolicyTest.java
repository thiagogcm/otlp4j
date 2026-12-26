package dev.nthings.otlp4j.core.policy;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class BackoffPolicyTest {

    @Test
    @DisplayName("backoff waits grow by the multiplier up to the maximum")
    void backoffDelayGrowsToTheMaximum() {
        var backoff = new BackoffPolicy(Duration.ofMillis(100), 2.0, 0.0, Duration.ofMillis(300));

        assertThat(IntStream.of(1, 2, 3, 5_000).mapToObj(backoff::delay)).containsExactly(
                Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofMillis(300), Duration.ofMillis(300));
    }

    @Test
    @DisplayName("a maximum of forever leaves the waits to grow without one")
    void backoffWithoutAMaximum() {
        var backoff = new BackoffPolicy(Duration.ofSeconds(1), 2.0, 0.0, ChronoUnit.FOREVER.getDuration());

        assertThat(backoff.delay(11)).isEqualTo(Duration.ofSeconds(1024));
        assertThat(backoff.delay(5_000)).isPositive();
    }
}
