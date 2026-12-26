package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayList;
import java.util.List;

/// Splits a payload into parts that weigh at most `maxBytes` each.
///
/// An encoded payload is first cut between its resource groups, which takes no decoding. Only what is still too
/// heavy is cut within a group.
///
/// The signal's own lossless splitter does that by item count, so a part's weight is only known once it is
/// weighed, which can mean encoding it. A cut therefore aims at the item count the payload's weight
/// suggests would fit, which saves the encodes that repeated halving would spend on the same items, and
/// recurses into any part that is still too heavy. It never aims above half, because a part can weigh
/// more than its share when items share overhead such as a profiles dictionary.
///
/// The cap yields where honouring it is impossible or absurd. One item above the cap stays whole. So
/// does a payload whose parts would weigh over [#MAX_SPLIT_COST] times the payload: every part repeats
/// its resource, scope and shared overhead, and when those nearly fill the cap each part holds few items
/// and the parts together dwarf the payload.
///
/// @param maxBytes the weight to stay within
/// @param sizer    weighs each part
record PayloadSplitter<T extends SignalData>(long maxBytes, PayloadSizer<T> sizer) {

    /// How many times its own weight a payload may cost to split. An ordinary split weighs about twice
    /// the payload; items sharing overhead that takes up most of the cap can approach this.
    private static final int MAX_SPLIT_COST = 64;

    List<WeighedPayload<T>> split(WeighedPayload<T> whole) {
        if (fits(whole)) {
            return List.of(whole);
        }
        var groups = whole.payload().splitEncoded(maxBytes);
        if (groups.size() <= 1) {
            return splitItems(whole);
        }
        var parts = new ArrayList<WeighedPayload<T>>();
        for (var group : groups) {
            parts.addAll(splitItems(sizer.weigh(group)));
        }
        return List.copyOf(parts);
    }

    /// Whether a payload stays as it is.
    private boolean fits(WeighedPayload<T> payload) {
        return payload.bytes() <= maxBytes || payload.items() <= 1;
    }

    private List<WeighedPayload<T>> splitItems(WeighedPayload<T> whole) {
        if (fits(whole)) {
            return List.of(whole);
        }
        var parts = new ArrayList<WeighedPayload<T>>();
        var budget = whole.bytes() > Long.MAX_VALUE / MAX_SPLIT_COST ? Long.MAX_VALUE : whole.bytes() * MAX_SPLIT_COST;
        return splitItems(whole, whole.payload().data(), budget, parts) < 0 ? List.of(whole) : List.copyOf(parts);
    }

    /// Adds the parts of `candidate` to `parts` and returns the weight left to spend, negative once the
    /// split has cost too much.
    ///
    /// @param batch the data of `candidate`, which an encoded payload would have to decode again
    private long splitItems(WeighedPayload<T> candidate, T batch, long budget, List<WeighedPayload<T>> parts) {
        if (fits(candidate)) {
            parts.add(candidate);
            return budget;
        }
        var payload = candidate.payload();
        var items = candidate.items();
        var fitting = (long) ((double) items * maxBytes / candidate.bytes());
        var remaining = budget;
        for (var data : payload.signal().split(batch, Math.clamp(fitting, 1, items / 2))) {
            var part = sizer.weigh(payload.withData(data));
            remaining = remaining < part.bytes() ? -1 : splitItems(part, data, remaining - part.bytes(), parts);
            if (remaining < 0) {
                return remaining;
            }
        }
        return remaining;
    }
}
