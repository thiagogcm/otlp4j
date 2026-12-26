package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedSet;
import org.jspecify.annotations.Nullable;

/// The traces that wait for their decision, and the decisions made last. Spans of a trace that is decided go straight
/// to the outbox or are dropped.
///
/// Thread-safe.
final class TraceBuffer {

    /// A trace to decide about.
    ///
    /// @param parts the spans that have arrived. More may arrive until it is settled
    /// @param bytes the heap that they take
    record Candidate(TraceId trace, List<TracesData> parts, long bytes) {}

    private static final class Held {

        final Instant latestDecision;
        final List<Arrival.Fragment> fragments = new ArrayList<>(2);
        @Nullable Instant rootDecision;

        Held(Instant latestDecision) {
            this.latestDecision = latestDecision;
        }
    }

    private final TailSampler settings;
    private final SamplerMetrics metrics;
    private final HeldMemory memory;
    private final Outbox outbox;

    // In the order in which they are due.
    private final LinkedHashMap<TraceId, Held> waiting = new LinkedHashMap<>();
    private final SequencedSet<TraceId> waitingWithRoot = new LinkedHashSet<>();

    private final Map<TraceId, Threshold> decided;
    private boolean closed;

    TraceBuffer(TailSampler settings, SamplerMetrics metrics, HeldMemory memory, Outbox outbox) {
        this.settings = settings;
        this.metrics = metrics;
        this.memory = memory;
        this.outbox = outbox;
        this.decided = new LinkedHashMap<>() {
            @Override
            protected boolean removeEldestEntry(Map.Entry<TraceId, Threshold> eldest) {
                return size() > settings.rememberedDecisions();
            }
        };
    }

    /// Takes over the spans of a request that has its room in memory.
    ///
    /// @return false when the buffer is closed and took nothing
    synchronized boolean add(Arrival arrival, Instant now) {
        if (closed) {
            return false;
        }
        for (var fragment : arrival.fragments()) {
            var decision = decided.get(fragment.trace());
            if (fragment.trace().isEmpty()) {
                // Nothing tells which trace the spans belong to.
                outbox.add(fragment, Threshold.NONE);
            } else if (decision == null) {
                hold(fragment, now);
            } else {
                metrics.late(fragment.spanCount());
                follow(decision, fragment);
            }
        }
        return true;
    }

    private void hold(Arrival.Fragment fragment, Instant now) {
        var held = waiting.computeIfAbsent(fragment.trace(), _ -> new Held(now.plus(settings.decisionWait())));
        held.fragments.add(fragment);
        if (fragment.hasRoot() && held.rootDecision == null) {
            held.rootDecision = now.plus(settings.rootWait());
            waitingWithRoot.add(fragment.trace());
        }
    }

    private void follow(Threshold decision, Arrival.Fragment fragment) {
        if (decision.equals(Threshold.ALL)) {
            metrics.dropped(fragment.spanCount());
            memory.release(fragment);
        } else {
            outbox.add(fragment, decision);
        }
    }

    /// A trace whose time has come, or null when there is none.
    synchronized @Nullable Candidate due(Instant now) {
        var oldest = waiting.firstEntry();
        if (oldest != null && !oldest.getValue().latestDecision.isAfter(now)) {
            return candidate(oldest.getKey(), oldest.getValue());
        }
        if (waitingWithRoot.isEmpty()) {
            return null;
        }
        var trace = waitingWithRoot.getFirst();
        var held = waiting.get(trace);
        return held.rootDecision.isAfter(now) ? null : candidate(trace, held);
    }

    /// The trace that has waited longest, or null when none waits.
    synchronized @Nullable Candidate oldest() {
        var oldest = waiting.firstEntry();
        return oldest == null ? null : candidate(oldest.getKey(), oldest.getValue());
    }

    private static Candidate candidate(TraceId trace, Held held) {
        return new Candidate(
                trace,
                held.fragments.stream().map(Arrival.Fragment::spans).toList(),
                held.fragments.stream().mapToLong(Arrival.Fragment::bytes).sum());
    }

    /// Applies a decision to all spans of a trace, those that arrived in the meantime and those still to come included.
    synchronized void settle(TraceId trace, Threshold decision) {
        decided.put(trace, decision);
        waitingWithRoot.remove(trace);
        waiting.remove(trace).fragments.forEach(fragment -> follow(decision, fragment));
    }

    /// How many traces wait.
    synchronized int size() {
        return waiting.size();
    }

    /// Takes no more spans from now on.
    ///
    /// @return false when it was closed before
    synchronized boolean close() {
        var wasOpen = !closed;
        closed = true;
        return wasOpen;
    }
}
