package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.service.internal.ApplicationInput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Runs the components of one validated gateway. It starts them downstream first, so that a component is
/// live before anything reaches it, and flushes and shuts them down upstream first, so that each hands on
/// what it holds before the next is asked.
///
/// Every operation blocks its caller for the time budget at most. A component that hangs past it is left
/// behind on a virtual thread, and nothing else is called on it until it returns.
///
/// A runtime starts once. Failures carry the component they came from in a [GatewayLifecycleException].
public final class GatewayRuntime implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GatewayRuntime.class);

    private enum State { NEW, STARTING, RUNNING, CLOSED }

    private final String dot;
    private final ServiceOptions options;
    private final Map<ComponentKey, Component> byKey = new LinkedHashMap<>();
    private final List<ComponentLifecycle> downstreamFirst = new ArrayList<>();
    private final LossLedger losses = new LossLedger();
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);
    private final CountDownLatch released = new CountDownLatch(1);

    /// @param dot        the Graphviz rendering [#describe()] returns
    /// @param components the components in creation order, each after everything downstream of it
    GatewayRuntime(String dot, ServiceOptions options, List<ComponentRef> components) {
        this.dot = dot;
        this.options = options;
        // A component that a factory shares between registrations has one lifecycle.
        var seen = new IdentityHashMap<Component, Boolean>();
        for (var ref : components) {
            byKey.putIfAbsent(ref.key(), ref.component());
            if (seen.put(ref.component(), Boolean.TRUE) == null) {
                downstreamFirst.add(new ComponentLifecycle(ref.key().id(), ref.component(), losses));
            }
        }
    }

    /// Starts every component within the configured deadline. When one fails, all of them are shut down
    /// again, because a factory may have acquired resources before the start.
    ///
    /// @throws GatewayLifecycleException when a component could not start in time
    /// @throws IllegalStateException     when the gateway was started or shut down before
    public void start() {
        if (!state.compareAndSet(State.NEW, State.STARTING)) {
            throw new IllegalStateException("gateway cannot start in state " + state);
        }
        log.debug("the graph of the gateway:\n{}", dot);
        var begun = System.nanoTime();
        var budget = TimeBudget.of(options.startDeadline());
        try {
            for (var component : downstreamFirst) {
                if (state.get() != State.STARTING) {
                    break;
                }
                component.start(budget);
            }
            if (!state.compareAndSet(State.STARTING, State.RUNNING)) {
                throw new IllegalStateException("shutdown requested during start");
            }
            log.info("gateway started in {} ms, with {}", millisSince(begun), ids());
        } catch (Error | RuntimeException failure) {
            // Otherwise the shutdown that was requested releases the components.
            if (state.compareAndSet(State.STARTING, State.CLOSED)) {
                release(TimeBudget.of(options.shutdownDeadline()), failure);
            }
            throw failure;
        }
    }

    /// Waits until everything submitted or received before this call is delivered, and returns the losses
    /// since the last report.
    ///
    /// @param timeout how long to wait
    /// @throws GatewayLifecycleException when a component failed or ran out of time; the losses stay for the
    ///                                   next flush or the shutdown
    public FlushReport flush(Duration timeout) {
        var budget = TimeBudget.of(timeout);
        requireRunning();
        var failure = upstreamFirst(null, component -> component.flush(budget));
        rethrow(failure);
        return losses.take();
    }

    /// Stops the gateway and releases its resources. Only the first call does so and reports what went
    /// wrong; a later one just waits for it to end.
    ///
    /// @param timeout how long to wait
    /// @throws GatewayLifecycleException when a component failed or ran out of time, or a loss had not been
    ///                                   reported yet
    public void shutdown(Duration timeout) {
        var budget = TimeBudget.of(timeout);
        if (state.getAndSet(State.CLOSED) != State.CLOSED) {
            rethrow(release(budget, null));
            return;
        }
        try {
            if (!released.await(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw new GatewayLifecycleException(null, "the gateway was still shutting down at the deadline", null);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new GatewayLifecycleException(null, "interrupted while the gateway was shutting down", interrupted);
        }
    }

    /// Shuts down within the configured deadline.
    @Override
    public void close() {
        shutdown(options.shutdownDeadline());
    }

    private static long millisSince(long nanoTime) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - nanoTime);
    }

    /// The component ids, each once, upstream first.
    private String ids() {
        return downstreamFirst.reversed().stream()
                .map(component -> component.id().toString())
                .distinct()
                .collect(Collectors.joining(", "));
    }

    private @Nullable Throwable release(TimeBudget budget, @Nullable Throwable primary) {
        log.info("gateway stopping, with {}", ids());
        var begun = System.nanoTime();
        try {
            var failure = upstreamFirst(primary, component -> component.shutdown(budget));
            log.info("gateway stopped in {} ms", millisSince(begun));
            var lost = losses.take();
            return lost.isSuccess() ? failure : combine(failure, new GatewayLifecycleException(
                    null, "the gateway stopped with losses it had not reported: " + lost, lost.firstFailure()));
        } finally {
            released.countDown();
        }
    }

    /// Runs `operation` on every component, also after one has failed.
    ///
    /// @return the first failure, which carries the later ones, or `primary` when there was one
    private @Nullable Throwable upstreamFirst(@Nullable Throwable primary, Consumer<ComponentLifecycle> operation) {
        var first = primary;
        for (var component : downstreamFirst.reversed()) {
            try {
                operation.accept(component);
            } catch (Error | RuntimeException failure) {
                first = combine(first, failure);
            }
        }
        return first;
    }

    private static Throwable combine(@Nullable Throwable first, Throwable next) {
        if (first == null) {
            return next;
        }
        if (first != next) {
            first.addSuppressed(next);
        }
        return first;
    }

    private static void rethrow(@Nullable Throwable failure) {
        switch (failure) {
            case null -> { }
            case Error error -> throw error;
            case RuntimeException runtime -> throw runtime;
            default -> throw new IllegalStateException(failure);
        }
    }

    private void requireRunning() {
        if (state.get() != State.RUNNING) {
            throw new IllegalStateException("gateway is not running");
        }
    }

    /// The input an application submits telemetry through.
    ///
    /// @param handle a handle from the builder this gateway was built with
    @SuppressWarnings("unchecked")
    public <T> TelemetryInput<T> input(InputHandle<T> handle) {
        Objects.requireNonNull(handle, "handle");
        if (component(ComponentKind.RECEIVER, handle.id()).orElse(null) instanceof ApplicationInput<?> input
                && input.belongsTo(handle.owner().inputOwner())) {
            return new LiveInput<>(handle.signal(), (ApplicationInput<T>) input);
        }
        throw new IllegalArgumentException("input handle does not belong to this gateway");
    }

    private final class LiveInput<T> implements TelemetryInput<T> {

        private final SignalDescriptor<T> signal;
        private final ApplicationInput<T> input;

        LiveInput(SignalDescriptor<T> signal, ApplicationInput<T> input) {
            this.signal = signal;
            this.input = input;
        }

        @Override
        public SignalDescriptor<T> signal() {
            return signal;
        }

        @Override
        public CompletionStage<DeliveryResult> submit(T batch, ConsumeContext context) {
            requireRunning();
            return input.submit(batch, context);
        }

        @Override
        public FlushReport flush(Duration timeout) {
            return GatewayRuntime.this.flush(timeout);
        }
    }

    /// The live component of a kind and id, for inspection: the gateway drives its lifecycle. An exporter
    /// that carries several signals resolves to its part for one of them.
    ///
    /// @return the component, or empty when the gateway has none
    public Optional<Component> component(ComponentKind kind, ComponentId id) {
        return Optional.ofNullable(byKey.get(new ComponentKey(kind, id)));
    }

    /// The live component of an id that only one kind of component uses. A receiver and an exporter may
    /// share an id; [#component(ComponentKind, ComponentId)] tells them apart.
    ///
    /// @return the component, or empty when the gateway has none
    /// @throws IllegalArgumentException when components of several kinds have the id
    public Optional<Component> component(ComponentId id) {
        var matches = byKey.entrySet().stream().filter(entry -> entry.getKey().id().equals(id)).toList();
        if (matches.size() > 1) {
            throw new IllegalArgumentException("component id " + id + " is registered under more than one kind; "
                    + "use component(ComponentKind, ComponentId)");
        }
        return matches.stream().map(Map.Entry::getValue).findFirst();
    }

    /// The port a started component listens on, also when the operating system chose it.
    ///
    /// @param id the component id, resolved as by [#component(ComponentId)]
    /// @return the port, or empty when the component does not exist or does not listen
    public OptionalInt boundPort(ComponentId id) {
        return component(id).orElse(null) instanceof NetworkBound bound
                ? OptionalInt.of(bound.port())
                : OptionalInt.empty();
    }

    /// @return the gateway's pipelines as a Graphviz graph
    public String describe() {
        return dot;
    }
}
