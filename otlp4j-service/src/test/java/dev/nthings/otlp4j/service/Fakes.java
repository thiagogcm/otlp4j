package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.component.SignalSupport;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

/// Shared fake components and factories for the graph, ordering, and diagnostic tests. They record
/// their instantiation, start, and shutdown into a shared log so a test can assert the graph-derived
/// order, and they can be told to fail on start to exercise rollback. Restricting a factory's
/// supported signals exercises the signal-support diagnostics.
final class Fakes {

    private Fakes() {}

    /// A shared, thread-safe record of lifecycle events across a set of fakes.
    static final class Log {
        private final List<String> events = new CopyOnWriteArrayList<>();

        void record(String event) {
            events.add(event);
        }

        List<String> events() {
            return List.copyOf(events);
        }
    }

    /// The one config shared by every fake, carrying the lifecycle-behaviour switches a test toggles.
    ///
    /// @param failStart    whether start fails
    /// @param failShutdown whether shutdown fails
    /// @param failFlush    whether force-flush fails
    /// @param hangStart    whether start never returns (to force a timeout)
    record Config(boolean failStart, boolean failShutdown, boolean failFlush, boolean hangStart)
            implements ComponentConfig {
        static Config ok() {
            return new Config(false, false, false, false);
        }

        static Config failingStart() {
            return new Config(true, false, false, false);
        }

        static Config failingShutdown() {
            return new Config(false, true, false, false);
        }

        static Config failingFlush() {
            return new Config(false, false, true, false);
        }

        static Config hangingStart() {
            return new Config(false, false, false, true);
        }
    }

    /// The lifecycle the fakes share: it records each call, and fails or hangs where the config says so.
    private interface Scripted extends Component {

        ComponentId id();

        Log log();

        Config config();

        @Override
        default void start() throws InterruptedException {
            log().record("start:" + id());
            if (config().hangStart()) {
                new CountDownLatch(1).await();
            }
            failIf(config().failStart(), "start");
        }

        @Override
        default FlushReport flush(TimeBudget budget) {
            log().record("flush:" + id());
            failIf(config().failFlush(), "flush");
            return FlushReport.empty();
        }

        @Override
        default void shutdown(TimeBudget budget) {
            log().record("shutdown:" + id());
            failIf(config().failShutdown(), "shutdown");
        }

        private void failIf(boolean fails, String phase) {
            if (fails) {
                throw new IllegalStateException(phase + " of " + id() + " failed on purpose");
            }
        }
    }

    // ---- receiver --------------------------------------------------------------------------------

    record ReceiverImpl(ComponentId id, Log log, Config config, SignalConsumers consumers)
            implements Receiver, NetworkBound, Scripted {

        @Override
        public int port() {
            return 45678;
        }
    }

    static final class ReceiverFactoryImpl implements ReceiverFactory<Config>, SignalSupport {
        private final String type;
        private final Log log;
        private final Set<SignalDescriptor<?>> supported;

        ReceiverFactoryImpl(String type, Log log, Set<SignalDescriptor<?>> supported) {
            this.type = type;
            this.log = log;
            this.supported = supported;
        }

        @Override
        public Config defaultConfig() {
            return Config.ok();
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public boolean supportsSignal(SignalDescriptor<?> signal) {
            return supported == null || supported.contains(signal);
        }

        @Override
        public Receiver create(CreateContext ctx, Config config, SignalConsumers consumers) {
            log.record("create:" + ctx.id());
            return new ReceiverImpl(ctx.id(), log, config, consumers);
        }
    }

    // ---- processor -------------------------------------------------------------------------------

    record ProcessorImpl<T>(ComponentId id, Log log, Config config, SignalConsumer<T> next)
            implements Processor<T>, Scripted {

        @Override
        public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
            log.record("consume:" + id);
            return next.consume(context, data);
        }
    }

    static final class ProcessorFactoryImpl implements ProcessorFactory<Config>, SignalSupport {
        private final String type;
        private final Log log;
        private final Set<SignalDescriptor<?>> supported;

        ProcessorFactoryImpl(String type, Log log, Set<SignalDescriptor<?>> supported) {
            this.type = type;
            this.log = log;
            this.supported = supported;
        }

        @Override
        public Config defaultConfig() {
            return Config.ok();
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public boolean supportsSignal(SignalDescriptor<?> signal) {
            return supported == null || supported.contains(signal);
        }

        @Override
        public <T> Processor<T> create(
                CreateContext ctx, Config config, SignalDescriptor<T> signal, SignalConsumer<T> next) {
            log.record("create:" + ctx.id());
            return new ProcessorImpl<>(ctx.id(), log, config, next);
        }
    }

    // ---- exporter --------------------------------------------------------------------------------

    record ExporterImpl<T>(
            ComponentId id, Log log, Config config, SignalDescriptor<T> signal, DeliveryResult outcome)
            implements Exporter<T>, Scripted {

        @Override
        public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
            log.record("consume:" + id);
            return CompletableFuture.completedFuture(
                    outcome != null ? outcome : DeliveryResult.accepted(provenance()));
        }

        private Provenance provenance() {
            return new Provenance(id, ComponentKind.EXPORTER, signal);
        }
    }

    static final class ExporterFactoryImpl implements ExporterFactory<Config>, SignalSupport {
        private final String type;
        private final Log log;
        private final Set<SignalDescriptor<?>> supported;
        private final DeliveryResult outcome;

        ExporterFactoryImpl(String type, Log log, Set<SignalDescriptor<?>> supported, DeliveryResult outcome) {
            this.type = type;
            this.log = log;
            this.supported = supported;
            this.outcome = outcome;
        }

        @Override
        public Config defaultConfig() {
            return Config.ok();
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public boolean supportsSignal(SignalDescriptor<?> signal) {
            return supported == null || supported.contains(signal);
        }

        @Override
        public <T> Exporter<T> create(
                CreateContext ctx, Config config, SignalDescriptor<T> signal) {
            log.record("create:" + ctx.id());
            return new ExporterImpl<>(ctx.id(), log, config, signal, outcome);
        }
    }

    // ---- connector -------------------------------------------------------------------------------

    record ConnectorImpl<I>(ComponentId id, Log log, Config config, SignalPair<?, ?> pair)
            implements Connector<I>, Scripted {

        @Override
        public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<I> data) {
            log.record("consume:" + id);
            return CompletableFuture.completedFuture(
                    DeliveryResult.accepted(new Provenance(id, ComponentKind.CONNECTOR, pair.from())));
        }
    }

    static final class ConnectorFactoryImpl implements ConnectorFactory<Config> {
        private final String type;
        private final Log log;
        private final Set<SignalPair<?, ?>> pairs;

        ConnectorFactoryImpl(String type, Log log, Set<SignalPair<?, ?>> pairs) {
            this.type = type;
            this.log = log;
            this.pairs = pairs;
        }

        @Override
        public Config defaultConfig() {
            return Config.ok();
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public Set<SignalPair<?, ?>> supportedPairs() {
            return pairs;
        }

        @Override
        public <I, O> Connector<I> create(
                CreateContext ctx, Config config, SignalPair<I, O> pair, SignalConsumer<O> next) {
            log.record("create:" + ctx.id());
            return new ConnectorImpl<>(ctx.id(), log, config, pair);
        }
    }

    static Set<SignalPair<?, ?>> pairs(SignalPair<?, ?>... p) {
        return Set.of(p);
    }

    static Set<SignalDescriptor<?>> signals(SignalDescriptor<?>... s) {
        return Collections.unmodifiableSet(new LinkedHashSet<>(List.of(s)));
    }
}
