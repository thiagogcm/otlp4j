package dev.nthings.otlp4j.core.policy;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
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
}
