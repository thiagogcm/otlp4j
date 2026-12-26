package dev.nthings.otlp4j.components.sampling;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ThresholdTest {

    /// The table of the specification, for four digits of precision.
    @ParameterizedTest
    @CsvSource({
            "1, 0", "2, 8", "3, aaab", "4, c", "5, cccd", "8, e", "10, e666", "16, f", "100, fd70a", "1000, ffbe77",
            "10000, fff9724", "100000, ffff583a", "1000000, ffffef39"
    })
    void keepsOneInSoManyTraces(int one, String digits) {
        var threshold = Threshold.of(1.0 / one);

        assertThat(threshold.traceState()).isEqualTo("ot=th:" + digits);
        assertThat(Threshold.parse(digits, 0, digits.length())).isEqualTo(threshold);
    }
}
