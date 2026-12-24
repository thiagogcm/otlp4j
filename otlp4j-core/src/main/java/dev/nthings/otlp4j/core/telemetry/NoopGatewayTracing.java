package dev.nthings.otlp4j.core.telemetry;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Span;
import java.util.List;
import java.util.Map;
import java.util.Optional;

enum NoopGatewayTracing implements GatewayTracing, GatewayTracing.Span {

    INSTANCE;

    @Override
    public Span receive(ComponentId receiver, Signal<?> signal, Map<String, List<String>> headers) {
        return this;
    }

    @Override
    public Span export(ComponentId exporter, Signal<?> signal, List<TraceContext> origins) {
        return this;
    }

    @Override
    public Optional<TraceContext> context() {
        return Optional.empty();
    }

    @Override
    public void carries(Payload<?> payload, long bytes) {}

    @Override
    public void retries(String failure) {}

    @Override
    public void end(DeliveryResult result) {}

    @Override
    public void fail(String reason) {}
}
