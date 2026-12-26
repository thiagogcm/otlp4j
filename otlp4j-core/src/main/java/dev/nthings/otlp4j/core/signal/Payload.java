package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayList;
import java.util.List;

/// One immutable batch of telemetry on its way through a pipeline.
///
/// A payload that arrived over the wire decodes its batch only when [#data()] is called. Counting its items and
/// reading its resources do not need that.
///
/// @param <T> the signal's domain batch type
public interface Payload<T extends SignalData> {

    /// A payload that carries `batch`.
    static <T extends SignalData> Payload<T> of(T batch) {
        return new DomainPayload<>(Signal.of(batch), batch);
    }

    Signal<T> signal();

    /// The batch. The first call may decode it.
    T data();

    /// The number of spans, data points, log records or profiles. It does not decode [#data()].
    long itemCount();

    /// The attributes of the resource of each resource group, in order. It does not decode [#data()].
    List<Attributes> resourceAttributes();

    /// A payload of the same signal that carries `replacement`, which may be this one when nothing changed.
    Payload<T> withData(T replacement);

    /// One payload with the resource groups of this one, followed by those of `others`.
    ///
    /// @param others payloads of the same signal
    default Payload<T> mergedWith(List<? extends Payload<T>> others) {
        var batches = new ArrayList<T>(others.size() + 1);
        batches.add(data());
        for (var other : others) {
            batches.add(other.data());
        }
        return withData(signal().merge(batches));
    }

    /// Divides the resource groups among payloads that take at most `maxBytes` each when encoded, as long as that takes
    /// no decoding. A part with a single resource group may take more.
    ///
    /// @return the parts in order, without groups that have no items, or this payload alone
    default List<Payload<T>> splitEncoded(long maxBytes) {
        return List.of(this);
    }
}
