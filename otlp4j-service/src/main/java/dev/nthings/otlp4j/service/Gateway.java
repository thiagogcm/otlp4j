package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.service.internal.ApplicationInput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Takes telemetry in, passes it through pipelines and delivers it. [#builder] describes one.
///
/// A gateway starts its components downstream first, so that a component is live before anything reaches it, and
/// flushes and shuts them down upstream first, so that each hands on what it holds before the next is asked.
///
/// Every operation blocks its caller for the timeout at most. A component that hangs past it is left behind on a
/// virtual thread, and nothing else is called on it until it returns. Failures carry the component they came from in a
/// [GatewayLifecycleException].
///
/// A gateway starts once.
public final class Gateway implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Gateway.class);

    private enum State { NEW, STARTING, RUNNING, CLOSED }

    private final GatewayBuilder builder;
    private final String graph;
    private final Duration startTimeout;
    private final Duration shutdownTimeout;
    private final Map<ComponentKey, Component> byKey = new LinkedHashMap<>();
    private final List<ComponentLifecycle> downstreamFirst = new ArrayList<>();
    private final LossLedger losses = new LossLedger();
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);
    private final CountDownLatch released = new CountDownLatch(1);

    /// @param builder    the builder whose handles name the components
    /// @param graph      what [#toGraphviz] returns
    /// @param components the components in creation order, each after everything downstream of it
    Gateway(GatewayBuilder builder, String graph, Duration startTimeout, Duration shutdownTimeout,
            List<ComponentRef> components) {
        this.builder = builder;
        this.graph = graph;
        this.startTimeout = startTimeout;
        this.shutdownTimeout = shutdownTimeout;
        // A component that a factory shares between registrations has one lifecycle.
        var seen = new IdentityHashMap<Component, Boolean>();
        for (var ref : components) {
            byKey.putIfAbsent(ref.key(), ref.component());
            if (seen.put(ref.component(), Boolean.TRUE) == null) {
                downstreamFirst.add(new ComponentLifecycle(ref.key().id(), ref.component(), losses));
            }
        }
    }

    /// Describes a gateway.
    public static GatewayBuilder builder() {
        return new GatewayBuilder();
    }

    /// Starts every component within [GatewayBuilder#startTimeout]. When one fails, all of them are shut down again,
    /// because a factory may have acquired resources before the start.
    ///
    /// @return this gateway, for a `try` with resources
    /// @throws GatewayLifecycleException when a component could not start in time
    /// @throws IllegalStateException     when the gateway was started or shut down before
    public Gateway start() {
        if (!state.compareAndSet(State.NEW, State.STARTING)) {
            throw new IllegalStateException("gateway cannot start in state " + state);
        }
        log.debug("the graph of the gateway:\n{}", graph);
        var begun = System.nanoTime();
        var budget = TimeBudget.of(startTimeout);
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
            return this;
        } catch (Error | RuntimeException failure) {
            // Otherwise the shutdown that was requested releases the components.
            if (state.compareAndSet(State.STARTING, State.CLOSED)) {
                release(TimeBudget.of(shutdownTimeout), failure);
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

    /// Shuts down within [GatewayBuilder#shutdownTimeout].
    @Override
    public void close() {
        shutdown(shutdownTimeout);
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
    /// @param handle a handle from the builder of this gateway
    public <T extends SignalData> TelemetryInput<T> input(InputHandle<T> handle) {
        // An input handle is registered with nothing but an input of its signal.
        @SuppressWarnings("unchecked")
        var input = (ApplicationInput<T>) component(handle);
        return new LiveInput<>(handle.signal(), input);
    }

    private final class LiveInput<T extends SignalData> implements TelemetryInput<T> {

        private final Signal<T> signal;
        private final ApplicationInput<T> input;

        LiveInput(Signal<T> signal, ApplicationInput<T> input) {
            this.signal = signal;
            this.input = input;
        }

        @Override
        public Signal<T> signal() {
            return signal;
        }

        @Override
        public DeliveryResult submit(T batch, ConsumeContext context) throws InterruptedException {
            requireRunning();
            return input.submit(batch, context);
        }

        @Override
        public FlushReport flush(Duration timeout) {
            return Gateway.this.flush(timeout);
        }
    }

    /// The port a receiver listens on, which is the real one when the operating system chose it.
    ///
    /// @param handle a handle from the builder of this gateway
    /// @throws IllegalArgumentException when the receiver does not listen on a port
    /// @throws IllegalStateException    when the gateway has not started
    public int port(ReceiverHandle handle) {
        if (component(handle) instanceof NetworkBound bound) {
            return bound.port();
        }
        throw new IllegalArgumentException(handle.key() + " does not listen on a port");
    }

    /// The gateway's pipelines as a Graphviz graph.
    public String toGraphviz() {
        return graph;
    }

    private Component component(ComponentHandle handle) {
        Objects.requireNonNull(handle, "handle");
        if (handle.owner() != builder) {
            throw new IllegalArgumentException(handle.key() + " belongs to another gateway");
        }
        var component = byKey.get(handle.key());
        if (component == null) {
            throw new IllegalArgumentException(handle.key() + " was registered after this gateway was built");
        }
        return component;
    }
}
