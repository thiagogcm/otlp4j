package dev.nthings.otlp4j.core.telemetry;

import java.util.Map;
import java.util.function.LongSupplier;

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
