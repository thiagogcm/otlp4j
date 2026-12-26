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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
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
    void aimsAtTheCapInsteadOfHalvingWhenWeightFollowsItemCount() {
        var weighings = new AtomicInteger();
        PayloadSizer<TracesData> counting = payload -> {
            weighings.incrementAndGet();
            return SIZER.sizeOf(payload);
        };

        var parts = split(1024, 1_010, counting);

        assertThat(parts).allSatisfy(part -> assertThat(part.bytes()).isLessThanOrEqualTo(1_010));
        // Halving would weigh every level of a tree seven deep, about 250 times.
        assertThat(weighings).hasValueLessThan(150);
    }

    @Test
    void neverAimsAboveHalfBecauseItemsCanShareOverhead() {
        var weighings = new AtomicInteger();
        // A part keeps the whole shared overhead, so the payload's weight overstates what fits.
        PayloadSizer<TracesData> sharedOverhead = payload -> {
            weighings.incrementAndGet();
            return 900L + 10L * payload.itemCount();
        };

        var parts = split(1024, 1_000, sharedOverhead);

        assertThat(parts).allSatisfy(part -> assertThat(part.bytes()).isLessThanOrEqualTo(1_000));
        assertThat(weighings).hasValueLessThan(500);
    }

    @Test
    void leavesAPayloadWholeWhenSplittingWouldMultiplyIt() {
        // Shared overhead fills all but ten bytes of every part, so 5,000 spans need 500 full parts.
        PayloadSizer<TracesData> nearlyFull = payload -> 990L + payload.itemCount();

        assertThat(split(5_000, 1_000, nearlyFull)).extracting(WeighedPayload::items).containsExactly(5_000L);
    }

    @Test
    void cutsAnEncodedPayloadBetweenItsResourcesAndDecodesOnlyAGroupThatIsTooHeavy() {
        var decoded = new ArrayList<Long>();
        Payload<TracesData> payload = new Groups(List.of(2, 1, 5, 2), decoded);

        var parts = new PayloadSplitter<>(310, SIZER).split(SIZER.weigh(payload));

        assertThat(parts).extracting(WeighedPayload::items).startsWith(3L).endsWith(2L);
        assertThat(parts).allSatisfy(part -> assertThat(part.bytes()).isLessThanOrEqualTo(310));
        assertThat(parts.stream().mapToLong(WeighedPayload::items).sum()).isEqualTo(10);
        assertThat(decoded).containsExactly(5L);
    }

    /// A payload that can be cut between resource groups with these numbers of spans.
    ///
    /// @param decoded notes the number of spans of every payload that was decoded
    private record Groups(List<Integer> spans, List<Long> decoded) implements Payload<TracesData> {

        @Override
        public Signal<TracesData> signal() {
            return Signal.TRACES;
        }

        @Override
        public TracesData data() {
            decoded.add(itemCount());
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
            assertThat(maxBytes).isEqualTo(310);
            return List.of(new Groups(spans.subList(0, 2), decoded), new Groups(spans.subList(2, 3), decoded),
                    new Groups(spans.subList(3, 4), decoded));
        }
    }

    @Test
    void leavesASingleItemAboveTheCapWhole() {
        assertThat(split(1, 50, SIZER)).extracting(WeighedPayload::items).containsExactly(1L);
    }
}
