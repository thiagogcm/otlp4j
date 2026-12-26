package dev.nthings.otlp4j.components.sampling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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

    @ParameterizedTest
    @ValueSource(strings = {"", "C", "8 ", "g", "000000000000000"})
    void whatIsNotOneToFourteenHexadecimalDigitsIsNoThreshold(String text) {
        assertThat(Threshold.parse(text, 0, text.length())).isNull();
    }

    @ParameterizedTest
    @ValueSource(doubles = {0, -0.1, 1.1, Double.NaN})
    void refusesWhatIsNoShare(double ratio) {
        assertThatIllegalArgumentException().isThrownBy(() -> Threshold.of(ratio));
    }

    @ParameterizedTest
    @ValueSource(doubles = {Double.MIN_VALUE, 1e-17, 1e-16, 0.999999999})
    void aRatioAtTheEdgeOfTheRangeStillKeepsSomething(double ratio) {
        assertThat(Threshold.of(ratio).keeps((1L << 56) - 1)).isTrue();
    }
}
