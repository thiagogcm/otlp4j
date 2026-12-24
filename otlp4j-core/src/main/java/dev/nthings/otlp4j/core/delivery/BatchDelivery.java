package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.delivery.storage.QueueStorage;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Turns a batch into requests and delivers them.
///
/// The payloads of a batch are merged here, on a worker, so that merging costs the senders nothing. When
/// they do not merge into one request within the size cap, because one of them cannot be decoded or
/// because the merged encoding outgrew the sum of its parts, the batch is halved until they do, down to a
/// payload alone as it arrived. A payload that cannot be merged therefore never takes the others down.
///
/// A payload leaves the storage once its request is finished.
final class BatchDelivery<T extends SignalData> {

    private static final Logger log = LoggerFactory.getLogger(BatchDelivery.class);

    /// A payload of the batch and what it holds, read once for however many groups the batch is divided into.
    private record Loaded<T extends SignalData>(Batch.Arrival<T> arrival, Payload<T> payload) {

        StoredPayload<T> stored() {
            return arrival.part();
        }
    }

    private final RequestDelivery<T> requests;
    private final PayloadSplitter<T> splitter;
    private final PayloadSizer<T> sizer;
    private final QueueStorage<T> storage;
    private final QueueLosses losses;
    private final StopSignal stop;

    BatchDelivery(
            RequestDelivery<T> requests,
            PayloadSplitter<T> splitter,
            QueueStorage<T> storage,
            QueueLosses losses,
            StopSignal stop) {
        this.requests = requests;
        this.splitter = splitter;
        this.sizer = splitter.sizer();
        this.storage = storage;
        this.losses = losses;
        this.stop = stop;
    }

    /// Delivers every payload of `batch`, unless the queue stops and a durable storage keeps the rest.
    ///
    /// @throws Error when the destination failed fatally; what was not delivered is then lost, or kept
    void deliver(Batch<T> batch) {
        var groups = new ArrayDeque<List<Loaded<T>>>();
        try {
            var loaded = load(batch.arrivals());
            if (!loaded.isEmpty()) {
                groups.push(loaded);
            }
            while (!groups.isEmpty() && !keepsTheRest()) {
                var group = groups.element();
                var merged = merge(group);
                if (merged.isEmpty()) {
                    groups.pop();
                    groups.push(group.subList(group.size() / 2, group.size()));
                    groups.push(group.subList(0, group.size() / 2));
                } else {
                    var context = new ConsumeContext(batch.metadata(), Deadline.never(), origins(group));
                    if (merged.stream().allMatch(request -> requests.deliver(request, context))) {
                        storage.remove(stored(group));
                        groups.pop();
                    }
                }
            }
        } catch (Error fatal) {
            if (!storage.isDurable()) {
                losses.failed(groups.stream().map(group -> items(stored(group))).toList(), fatal,
                        "delivery worker died of a fatal error: " + fatal);
            }
            throw fatal;
        }
    }

    private boolean keepsTheRest() {
        return storage.isDurable() && stop.isRaised();
    }

    /// Reads the payloads of a batch. One that cannot be read back is lost without the others.
    private List<Loaded<T>> load(List<Batch.Arrival<T>> arrivals) {
        var loaded = new ArrayList<Loaded<T>>(arrivals.size());
        for (var arrival : arrivals) {
            var part = arrival.part();
            try {
                loaded.add(new Loaded<>(arrival, part.load()));
            } catch (IOException | RuntimeException unreadable) {
                if (keepsTheRest()) {
                    // The storage may have been closed under a worker that outlived the shutdown.
                    return List.of();
                }
                losses.failed(List.of(part.items()), unreadable,
                        "could not be read back from the queue storage: " + unreadable);
                storage.remove(List.of(part));
            }
        }
        return loaded;
    }

    /// The requests that deliver `group`: its payloads merged into one, or none when it must be delivered
    /// in smaller groups. Only a payload on its own can take several.
    private List<Payload<T>> merge(List<Loaded<T>> group) {
        var first = group.getFirst();
        if (group.size() == 1) {
            return withinLimit(first);
        }
        try {
            var merged = first.payload().mergedWith(group.stream().skip(1).map(Loaded::payload).toList());
            return sizer.sizeOf(merged) <= splitter.maxBytes() ? List.of(merged) : List.of();
        } catch (RuntimeException unmergeable) {
            log.debug("{} payloads did not merge and are delivered in smaller groups", group.size(), unmergeable);
            return List.of();
        }
    }

    /// Splits a payload that an earlier run admitted under a larger request limit. The payload is finished
    /// once all its parts are, so a restart in between delivers all of them again.
    private List<Payload<T>> withinLimit(Loaded<T> loaded) {
        var whole = new WeighedPayload<>(loaded.payload(), loaded.stored().bytes());
        try {
            return splitter.split(whole).stream().map(WeighedPayload::payload).toList();
        } catch (RuntimeException indivisible) {
            log.debug("a payload above the request limit did not split and is delivered as it is", indivisible);
            return List.of(loaded.payload());
        }
    }

    private static <T extends SignalData> List<StoredPayload<T>> stored(List<Loaded<T>> group) {
        return group.stream().map(Loaded::stored).toList();
    }

    /// The spans a group comes from. The parts of one payload share theirs.
    private static <T extends SignalData> List<TraceContext> origins(List<Loaded<T>> group) {
        return group.stream().flatMap(loaded -> loaded.arrival().origins().stream()).distinct().toList();
    }

    static long items(List<? extends StoredPayload<?>> payloads) {
        return payloads.stream().mapToLong(StoredPayload::items).sum();
    }
}
