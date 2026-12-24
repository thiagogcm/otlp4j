# Observe a gateway

A gateway can tell you what it does with the telemetry that passes through it. Use this guide to choose the signal that answers your question, and to send the gateway's metrics and spans to your monitoring backend.

| Signal  | Answers                                                                | On by default      | Reference                     |
| ------- | ---------------------------------------------------------------------- | ------------------ | ----------------------------- |
| Metrics | Is something wrong, since when, and how much telemetry does it affect? | No                 | [Gateway metrics](metrics.md) |
| Spans   | What happened to this request, and which export carried it on?         | No                 | [Gateway tracing](tracing.md) |
| Logs    | Which component failed, and why?                                       | Yes, through SLF4J | [Gateway logs](logs.md)       |

All three name a component by its id, such as `otlp/in`, and the signal it was working on. You can therefore go from one to the next.

## Investigate a problem

Start with the metrics, because they cover every request. Metric names in this table leave out the prefix `otlp4j.`:

| Symptom                                       | Metrics that show it                                                                                          | Where to find the cause                                             |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Telemetry is missing at the destination       | `exporter.queue.lost.items`, or `permanent` outcomes in `receiver.request.items` and `exporter.export.items`  | The warning that reports the loss, with its reason                  |
| Senders get errors                            | `retryable` outcomes in `receiver.request.items`, `receiver.admission.rejected`, `receiver.request.malformed` | The status of the `receive` spans, or the debug log of the receiver |
| Telemetry arrives late                        | `exporter.queue.wait.duration` for the time in the queue, `exporter.export.duration` for the time on the wire | The `retry` events of the `export` spans                            |
| The queue grows                               | `exporter.queue.bytes` near the [capacity](queues.md#capacity), `exporter.export.retries`                     | The warning that names the destination and the number of failures   |
| Items disappear between receiver and exporter | `processor.dropped.items`, `processor.refused.items`                                                          | The rules of your filters and samplers, and your own processors     |

```mermaid
flowchart LR
    M[Metrics show a change] --> Q{One request<br/>or all of them?}
    Q -->|One| S[Follow its span to the export]
    Q -->|All| L[Read the warnings of the component]
    S --> D[Debug log of the component,<br/>for each retry and error answer]
    L --> D
```

## Send metrics and spans to OpenTelemetry

Add `otlp4j-opentelemetry`. If your application already configures OpenTelemetry, give its providers to the gateway:

```java
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;

// gateway is your GatewayBuilder, and openTelemetry your application's OpenTelemetry instance.
gateway.reportMetrics(OpenTelemetryGatewayMetrics.create(openTelemetry.getMeterProvider()))
        .reportSpans(OpenTelemetryGatewayTracing.create(openTelemetry.getTracerProvider()));
```

Metrics and tracing are independent, so you can install either one alone. A `Pipeline` builder has the same two methods. A [client or server without a gateway](transport.md#use-a-client-or-server-without-a-gateway) takes them in the `ComponentContext` that you open it with.

> **Keep the spans out of the gateway they describe.** Each export of a span would record another span, without end. The providers must export to the destination directly, or through a pipeline that has no tracing.

## Send them without an OpenTelemetry setup

If the application has no OpenTelemetry setup, pipelines can carry the metrics and spans to an OTLP destination. This example sends them to localhost port 4317:

```java
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.transport.OtlpExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;

var destination = OtlpExporter.grpc();
try (var ownMetrics = Pipeline.metrics().to(destination).start();
        var ownSpans = Pipeline.traces().to(destination).start();
        var meters = SdkMeterProvider.builder()
                .registerMetricReader(PeriodicMetricReader.create(SdkExporters.metrics(ownMetrics)))
                .build();
        var tracers = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(SdkExporters.spans(ownSpans)).build())
                .build();
        var running = gateway
                .reportMetrics(OpenTelemetryGatewayMetrics.create(meters))
                .reportSpans(OpenTelemetryGatewayTracing.create(tracers))
                .start()) {
    // Run until the application stops.
}
```

Two choices in this example matter:

- **The metrics and spans have their own pipelines.** They still leave when the gateway's exporter is the part that fails, and exporting them does not change them.
- **The gateway closes first, then the providers, then the pipelines.** A closing gateway drains its queues, so its last values and spans exist only after it has closed.

The [Collector demo](../otlp4j-samples/compose/README.md) runs this setup in front of an OpenTelemetry Collector.

To report to something other than OpenTelemetry, see [Extending otlp4j](extending.md#report-to-another-monitoring-system).
