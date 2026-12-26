package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.List;
import org.junit.jupiter.api.Test;

class PayloadSplitterTest {

    /// Ten bytes for the request and its grouping plus one hundred per span, so a part's weight is not
    /// the sum of its spans' weights.
    private static final PayloadSizer<TracesData> SIZER = payload -> 10L + 100L * payload.itemCount();

    private static List<WeighedPayload<TracesData>> split(int spans, long maxBytes, PayloadSizer<TracesData> sizer) {
        return new PayloadSplitter<>(maxBytes, sizer).split(sizer.weigh(traces(spans)));
    }

    @Test
    void splitsUntilEachPartFitsIncludingItsGroupOverhead() {
        // Two spans weigh 210, so a 200-byte cap leaves one span per part although 2 x 100 would fit.
        var parts = split(5, 200, SIZER);

        assertThat(parts).extracting(WeighedPayload::items).containsExactly(1L, 1L, 1L, 1L, 1L);
        assertThat(parts.stream().flatMap(part -> part.payload().data().spans().stream()).map(Span::name))
                .containsExactly("span-0", "span-1", "span-2", "span-3", "span-4");
    }

    @Test
    void leavesAPayloadWholeWhenSplittingWouldMultiplyIt() {
        // Shared overhead fills all but ten bytes of every part, so 5,000 spans need 500 full parts.
        PayloadSizer<TracesData> nearlyFull = payload -> 990L + payload.itemCount();

        assertThat(split(5_000, 1_000, nearlyFull)).extracting(WeighedPayload::items).containsExactly(5_000L);
    }

    @Test
    void cutsAnEncodedPayloadBetweenItsResourcesAndAGroupThatIsTooHeavyWithin() {
        Payload<TracesData> payload = new Groups(List.of(2, 1, 5, 2));

        var parts = new PayloadSplitter<>(310, SIZER).split(SIZER.weigh(payload));

        assertThat(parts).extracting(WeighedPayload::items).startsWith(3L).endsWith(2L);
        assertThat(parts).allSatisfy(part -> assertThat(part.bytes()).isLessThanOrEqualTo(310));
        assertThat(parts.stream().mapToLong(WeighedPayload::items).sum()).isEqualTo(10);
    }

    /// A payload that can be cut between resource groups with these numbers of spans.
    private record Groups(List<Integer> spans) implements Payload<TracesData> {

        @Override
        public Signal<TracesData> signal() {
            return Signal.TRACES;
        }

        @Override
        public TracesData data() {
            return traces(Math.toIntExact(itemCount())).data();
        }

        @Override
        public long itemCount() {
            return spans.stream().mapToLong(Integer::longValue).sum();
        }

        @Override
        public List<Attributes> resourceAttributes() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Payload<TracesData> withData(TracesData replacement) {
            return Payload.of(replacement);
        }

        @Override
        public List<Payload<TracesData>> splitEncoded(long maxBytes) {
            return List.of(new Groups(spans.subList(0, 2)), new Groups(spans.subList(2, 3)),
                    new Groups(spans.subList(3, 4)));
        }
    }

    @Test
    void leavesASingleItemAboveTheCapWhole() {
        assertThat(split(1, 50, SIZER)).extracting(WeighedPayload::items).containsExactly(1L);
    }
}
