package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

/// Components that log what happens to them, so that a test can check its order, and that fail or hang when told to.
final class Fakes {

    /// The step of its lifecycle at which a component misbehaves.
    enum Fault { NONE, START, HANGING_START, FLUSH, SHUTDOWN }

    static final int PORT = 45678;

    private final List<String> events = new CopyOnWriteArrayList<>();

    /// Everything that happened, as `step:id`.
    List<String> events() {
        return List.copyOf(events);
    }

    /// The ids of the components that went through `step`, in order.
    List<String> events(String step) {
        return events.stream()
                .filter(event -> event.startsWith(step + ":"))
                .map(event -> event.substring(step.length() + 1))
                .toList();
    }

    ReceiverFactory receiver(Signal<?>... supported) {
        return new FakeReceiverFactory(Fault.NONE, supported(supported));
    }

    ReceiverFactory receiver(Fault fault) {
        return new FakeReceiverFactory(fault, supported());
    }

    ProcessorFactory processor(String type, Signal<?>... supported) {
        return new FakeProcessorFactory(type, Fault.NONE, supported(supported));
    }

    ProcessorFactory processor(String type, Fault fault) {
        return new FakeProcessorFactory(type, fault, supported());
    }

    ExporterFactory exporter(String type, Signal<?>... supported) {
        return new FakeExporterFactory(type, Fault.NONE, supported(supported), DeliveryResult.accepted());
    }

    ExporterFactory exporter(String type, Fault fault) {
        return new FakeExporterFactory(type, fault, supported(), DeliveryResult.accepted());
    }

    ExporterFactory exporter(String type, DeliveryResult result) {
        return new FakeExporterFactory(type, Fault.NONE, supported(), result);
    }

    <I extends SignalData, O extends SignalData> ConnectorFactory<I, O> connector(
            String type, Signal<I> from, Signal<O> to) {
        return new FakeConnectorFactory<>(type, from, to);
    }

    /// All signals unless some are named.
    private static Set<Signal<?>> supported(Signal<?>... signals) {
        return signals.length == 0 ? Set.copyOf(Signal.values()) : Set.of(signals);
    }

    private abstract class Scripted implements Component {

        final ComponentId id;
        private final Fault fault;

        Scripted(ComponentId id, Fault fault) {
            this.id = id;
            this.fault = fault;
            events.add("create:" + id);
        }

        @Override
        public void start() throws InterruptedException {
            events.add("start:" + id);
            if (fault == Fault.HANGING_START) {
                new CountDownLatch(1).await();
            }
            failAt(Fault.START);
        }

        @Override
        public FlushReport flush(TimeBudget budget) {
            events.add("flush:" + id);
            failAt(Fault.FLUSH);
            return FlushReport.empty();
        }

        @Override
        public void shutdown(TimeBudget budget) {
            events.add("shutdown:" + id);
            failAt(Fault.SHUTDOWN);
        }

        private void failAt(Fault step) {
            if (fault == step) {
                throw new IllegalStateException(step + " of " + id + " failed on purpose");
            }
        }
    }

    private abstract class ScriptedConsumer<T extends SignalData> extends Scripted implements SignalConsumer<T> {

        private final SignalConsumer<T> next;

        ScriptedConsumer(ComponentId id, Fault fault, SignalConsumer<T> next) {
            super(id, fault);
            this.next = next;
        }

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws Exception {
            events.add("consume:" + id);
            return next.consume(context, payload);
        }
    }

    private final class FakeReceiver extends Scripted implements Receiver, NetworkBound {

        FakeReceiver(ComponentId id, Fault fault) {
            super(id, fault);
        }

        @Override
        public int port() {
            return PORT;
        }
    }

    private final class FakeProcessor<T extends SignalData> extends ScriptedConsumer<T> implements Processor<T> {

        FakeProcessor(ComponentId id, Fault fault, Downstream<T> next) {
            super(id, fault, next);
        }
    }

    private final class FakeExporter<T extends SignalData> extends ScriptedConsumer<T> implements Exporter<T> {

        FakeExporter(ComponentId id, Fault fault, DeliveryResult result) {
            super(id, fault, (_, _) -> result);
        }
    }

    private final class FakeConnector<I extends SignalData> extends ScriptedConsumer<I> implements Connector<I> {

        FakeConnector(ComponentId id) {
            super(id, Fault.NONE, (_, _) -> DeliveryResult.accepted());
        }
    }

    private final class FakeReceiverFactory implements ReceiverFactory {

        private final Fault fault;
        private final Set<Signal<?>> supported;

        FakeReceiverFactory(Fault fault, Set<Signal<?>> supported) {
            this.fault = fault;
            this.supported = supported;
        }

        @Override
        public String type() {
            return "receiver";
        }

        @Override
        public boolean supports(Signal<?> signal) {
            return supported.contains(signal);
        }

        @Override
        public Receiver create(ComponentContext ctx, SignalConsumers consumers) {
            return new FakeReceiver(ctx.id(), fault);
        }
    }

    private final class FakeProcessorFactory implements ProcessorFactory {

        private final String type;
        private final Fault fault;
        private final Set<Signal<?>> supported;

        FakeProcessorFactory(String type, Fault fault, Set<Signal<?>> supported) {
            this.type = type;
            this.fault = fault;
            this.supported = supported;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public boolean supports(Signal<?> signal) {
            return supported.contains(signal);
        }

        @Override
        public <T extends SignalData> Processor<T> create(ComponentContext ctx, Signal<T> signal, Downstream<T> next) {
            return new FakeProcessor<>(ctx.id(), fault, next);
        }
    }

    private final class FakeExporterFactory implements ExporterFactory {

        private final String type;
        private final Fault fault;
        private final Set<Signal<?>> supported;
        private final DeliveryResult result;

        FakeExporterFactory(String type, Fault fault, Set<Signal<?>> supported, DeliveryResult result) {
            this.type = type;
            this.fault = fault;
            this.supported = supported;
            this.result = result;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public boolean supports(Signal<?> signal) {
            return supported.contains(signal);
        }

        @Override
        public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
            return new FakeExporter<>(ctx.id(), fault, result);
        }
    }

    private final class FakeConnectorFactory<I extends SignalData, O extends SignalData>
            implements ConnectorFactory<I, O> {

        private final String type;
        private final Signal<I> from;
        private final Signal<O> to;

        FakeConnectorFactory(String type, Signal<I> from, Signal<O> to) {
            this.type = type;
            this.from = from;
            this.to = to;
        }

        @Override
        public String type() {
            return type;
        }

        @Override
        public Signal<I> from() {
            return from;
        }

        @Override
        public Signal<O> to() {
            return to;
        }

        @Override
        public Connector<I> create(ComponentContext ctx, Downstream<O> next) {
            return new FakeConnector<>(ctx.id());
        }
    }
}
