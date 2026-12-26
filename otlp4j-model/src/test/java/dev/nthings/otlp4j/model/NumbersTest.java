package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.OptionalDouble;
import java.util.stream.LongStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Numbers held without boxing")
class NumbersTest {

    @DisplayName("a builder collects more or fewer numbers than expected")
    @Test
    void buildersGrow() {
        for (var expected : List.of(0, 3, 20, 100)) {
            var builder = LongValues.builder(expected);
            LongStream.range(0, 20).forEach(builder::add);

            assertThat(builder.build()).containsExactlyElementsOf(LongStream.range(0, 20).boxed().toList());
        }
    }

    @DisplayName("a sum, minimum or maximum of zero is not a missing one")
    @Test
    void histogramsTellZeroFromMissing() {
        var bare = HistogramPoint.builder().count(1).build();
        assertThat(bare.sum()).isEmpty();
        assertThat(bare.min()).isEmpty();
        assertThat(bare.max()).isEmpty();

        var zeros = HistogramPoint.builder().count(1).sum(0).min(0).max(0).build();
        assertThat(zeros.sum()).isEqualTo(OptionalDouble.of(0));
        assertThat(zeros.min()).isEqualTo(OptionalDouble.of(0));
        assertThat(zeros.max()).isEqualTo(OptionalDouble.of(0));
    }
}
