package dev.nthings.otlp4j.core.telemetry;

import java.util.Map;
import java.util.function.LongSupplier;

/// The shared no-op [GatewayMetrics]: every instrument does nothing, so the default self-observability
/// posture costs a method call and no allocation. A component that is handed this registry allocates
/// no per-instrument state and its instrument calls resolve to shared singletons.
final class NoopGatewayMetrics implements GatewayMetrics {

    static final NoopGatewayMetrics INSTANCE = new NoopGatewayMetrics();

    private static final LongCounter NO_OP_COUNTER = delta -> {};

    private static final DurationHistogram NO_OP_HISTOGRAM = nanos -> {};

    private static final Registration NO_OP_REGISTRATION = () -> {};

    private NoopGatewayMetrics() {}

    @Override
    public LongCounter counter(String name, String unit, String description, Map<String, String> attributes) {
        return NO_OP_COUNTER;
    }

    @Override
    public DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes) {
        return NO_OP_HISTOGRAM;
    }

    @Override
    public Registration gauge(
            String name, String unit, String description, Map<String, String> attributes, LongSupplier value) {
        return NO_OP_REGISTRATION;
    }
}
