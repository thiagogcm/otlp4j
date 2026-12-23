/// The gateway self-observability SPI. `GatewayMetrics` is the counter, histogram, and gauge registry
/// every instrumented component reports through; `NoopGatewayMetrics` is the shared zero-cost default.
/// An adapter, such as the `otlp4j-opentelemetry` module's `OpenTelemetryGatewayMetrics`, turns the
/// instruments into real metrics.
@NullMarked
package dev.nthings.otlp4j.core.telemetry;

import org.jspecify.annotations.NullMarked;
