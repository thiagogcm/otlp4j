/// Connects otlp4j to OpenTelemetry Java in both directions.
///
/// `SdkExporters` bridges the SDK's push exporters to in-process otlp4j inputs. It snapshots SDK data
/// into the immutable otlp4j model before handing it to an input, and does not own, start, or close that
/// input. `OpenTelemetryGatewayMetrics` reports a gateway's own metrics through the OpenTelemetry API.
@org.jspecify.annotations.NullMarked
package dev.nthings.otlp4j.opentelemetry;
