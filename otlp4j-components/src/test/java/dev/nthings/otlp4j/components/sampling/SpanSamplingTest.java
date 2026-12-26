package dev.nthings.otlp4j.components.sampling;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class SpanSamplingTest {

    private static final Threshold QUARTER = Threshold.of(0.25);

    @Test
    void theLast56BitsOfTheTraceIdDecide() {
        assertThat(QUARTER.keeps(SpanSampling.randomness(span("ffffffffffffffffffbfffffffffffff", "")))).isFalse();
        assertThat(QUARTER.keeps(SpanSampling.randomness(span("000000000000000000c0000000000000", "")))).isTrue();
    }

    @Test
    void theRandomValueOfTheTraceStateDecidesInPlaceOfTheTraceId() {
        var span = span("00000000000000000000000000000001", "vendor=x,ot=rv:c0000000000000");

        assertThat(QUARTER.keeps(SpanSampling.randomness(span))).isTrue();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "none", value = {
            // Arrives as | leaves as
            "''                                  | ot=th:c",
            "vendor=x                            | ot=th:c,vendor=x",
            "vendor=x , ot=rv:fffffffffffff0;p:8 | ot=th:c;rv:fffffffffffff0;p:8,vendor=x",
            // Sampled before with a higher ratio, with a lower one, and with one that is not valid.
            "ot=th:8                             | ot=th:c",
            "vendor=x,ot=th:e                    | vendor=x,ot=th:e",
            "ot=th:C                             | ot=th:c",
            // Only an entry of that name counts, and what is missing between separators is dropped.
            "robot=th:8,,xot=th:8,               | ot=th:c,robot=th:8,xot=th:8",
            "ot=;p:8;                            | ot=th:c;p:8",
            "ot=                                 | ot=th:c",
            // The threshold would have rejected this very span.
            "ot=th:fffffffffffff8                | ot=th:c",
    })
    void aKeptSpanCarriesTheLowestRatioItWasSampledWith(String arriving, String leaving) {
        var span = span("000000000000000000fffffffffffff0", arriving);

        assertThat(SpanSampling.mark(span, QUARTER).traceState()).isEqualTo(leaving);
    }

    @Test
    void keepingEverythingClaimsNothingAboutEarlierSampling() {
        var id = "000000000000000000c0000000000000";

        assertThat(SpanSampling.mark(span(id, ""), Threshold.NONE).traceState()).isEmpty();
        assertThat(SpanSampling.mark(span(id, "ot=th:8"), Threshold.NONE).traceState()).isEqualTo("ot=th:8");
        assertThat(SpanSampling.mark(span(id, "ot=th:e,vendor=x"), Threshold.NONE).traceState())
                .as("a threshold that would have rejected the span")
                .isEqualTo("vendor=x");
    }

    @Test
    void aSpanWithoutATraceIdIsKeptAsItIs() {
        var span = span("", "");

        assertThat(QUARTER.keeps(SpanSampling.randomness(span))).isTrue();
        assertThat(SpanSampling.mark(span, QUARTER)).isEqualTo(span);
    }

    @Test
    void anEntryThatIsFullLosesTheOldThresholdRatherThanGoingBeyondItsLimit() {
        var other = "x:" + "a".repeat(247);
        var span = span("000000000000000000c0000000000000", "ot=th:8;" + other);

        assertThat(SpanSampling.mark(span, Threshold.of(0.3)).traceState()).isEqualTo("ot=" + other);
    }

    @Test
    void theLastEntryOfAFullTraceStateMakesRoom() {
        var entries = IntStream.rangeClosed(1, 32).mapToObj(i -> "vendor" + i + "=x").toList();
        var span = span("000000000000000000c0000000000000", String.join(",", entries));

        assertThat(SpanSampling.mark(span, QUARTER).traceState())
                .isEqualTo("ot=th:c," + String.join(",", entries.subList(0, 31)));
    }

    private static Span span(String traceId, String traceState) {
        return Fixtures.span("span", Span.Kind.SERVER).toBuilder().traceId(traceId).traceState(traceState).build();
    }
}
