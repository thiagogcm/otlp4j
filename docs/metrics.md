# Gateway metrics

A gateway can report how much telemetry it receives, exports, holds, and loses, and how long each step takes. Use this guide to send those metrics to your monitoring backend and to read them. Reporting is off until you install a metrics implementation.

Metrics tell you that something is wrong and since when. To find out why, follow a request in the [traces](tracing.md) or read the [logs](logs.md).

## Report through OpenTelemetry

Add `otlp4j-opentelemetry` and build the gateway with `OpenTelemetryGatewayMetrics`. It reports to any OpenTelemetry `MeterProvider`. If your application already configures OpenTelemetry, use its provider:

```java
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;

// builder is your GatewayBuilder, and openTelemetry your application's OpenTelemetry instance.
var metrics = OpenTelemetryGatewayMetrics.create(openTelemetry.getMeterProvider());
var gateway = builder.build(ComponentContext.defaults().withMetrics(metrics));
```

A receiver or exporter that you own without a gateway takes the same object through its builder's `.metrics(metrics)`.

If the application has no OpenTelemetry setup, a pipeline can carry the metrics to an OTLP destination. This example exports them every minute to localhost port 4317:

```java
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;

try (var ownMetrics = Pipeline.builder(METRICS)
        .to(new OtlpExporterFactory(), OtlpExporterConfig.defaults())
        .build()) {
    ownMetrics.start();
    try (var meterProvider = SdkMeterProvider.builder()
                    .registerMetricReader(PeriodicMetricReader.create(SdkExporters.metrics(ownMetrics)))
                    .build();
            var gateway = builder.build(ComponentContext.defaults()
                    .withMetrics(OpenTelemetryGatewayMetrics.create(meterProvider)))) {
        gateway.start();
        // Run until the application stops.
    }
}
```

Two choices in this example matter:

- **The metrics have their own pipeline.** They still leave when the gateway's exporter is the part that fails, and exporting them does not change them.
- **The gateway closes first, then the meter provider, then the pipeline.** A closing gateway drains its queues, so its last values exist only after it has closed.

The adapter keeps each instrument's name, unit, description, and attributes, under the instrumentation scope `dev.nthings.otlp4j`. Durations are histograms in seconds with bucket boundaries from 0.5 ms to 60 s. To choose other boundaries, register a view with your meter provider.

Gateways that share a meter provider need distinct component ids. Otherwise their counters add up and only one of their gauges is reported.

## Instruments

The bundled components report these instruments. An item is a span, a metric data point, a log record, or a profile.

| Instrument | Kind | Unit | Attributes | Reports |
| --- | --- | --- | --- | --- |
| `otlp4j.receiver.request.items` | Counter | `{item}` | component, signal, outcome | Items in the requests the receiver decoded |
| `otlp4j.receiver.request.duration` | Histogram | `s` | component, signal, outcome | Time from a decoded request to its result |
| `otlp4j.receiver.request.malformed` | Counter | `{request}` | component, signal | Requests the receiver could not decode |
| `otlp4j.receiver.admission.rejected` | Counter | `{request}` | component | Requests refused at [admission](transport.md#receiver-admission-and-size-limits) |
| `otlp4j.receiver.admission.in_flight.requests` | Gauge | `{request}` | component | Requests in flight |
| `otlp4j.receiver.admission.in_flight.bytes` | Gauge | `By` | component | Decoded request bytes in flight |
| `otlp4j.processor.dropped.items` | Counter | `{item}` | component, signal | Items the [filter](components.md#filtering-and-routing) discarded |
| `otlp4j.processor.refused.items` | Counter | `{item}` | component, signal | Items the [memory limiter](components.md#memory-limiting) refused |
| `otlp4j.exporter.queue.bytes` | Gauge | `By` | component, signal | Encoded bytes acknowledged and not yet delivered or given up |
| `otlp4j.exporter.queue.wait.duration` | Histogram | `s` | component, signal | Time the oldest payload of a batch waited for its first delivery |
| `otlp4j.exporter.queue.refused.items` | Counter | `{item}` | component, signal | Items refused to the sender because the queue was full, stopping, or failing to write to disk, or could never hold them |
| `otlp4j.exporter.queue.lost.items` | Counter | `{item}` | component, signal | Items acknowledged and then [lost](delivery.md#losses) |
| `otlp4j.exporter.export.items` | Counter | `{item}` | component, signal, outcome | Items in finished exports |
| `otlp4j.exporter.export.duration` | Histogram | `s` | component, signal, outcome | Time an export took, including its wire retries and the waits between them |
| `otlp4j.exporter.export.bytes` | Counter | `By` | component, signal | Encoded request bytes in finished exports, before compression |
| `otlp4j.exporter.export.retries` | Counter | `{retry}` | component, signal | Wire attempts beyond the first |

The attributes tell the series of one instrument apart:

| Attribute | Value |
| --- | --- |
| `otlp4j.component` | The component id, such as `otlp/in` |
| `otlp4j.signal` | `traces`, `metrics`, `logs`, or `profiles` |
| `otlp4j.outcome` | How the delivery ended, as listed below |

| Outcome | Meaning |
| --- | --- |
| `accepted` | The next step took the items. For an exporter with a queue, the receiver's next step is that queue |
| `retryable` | The items were rejected, and the sender may send them again |
| `permanent` | The items were rejected, and sending them again cannot help |

A partial success is one accepted delivery. Its rejected items count as `permanent`, because OTLP does not allow the sender to retry them. An export that was cancelled counts as `retryable`.

## Read the metrics

| Question | Where to look |
| --- | --- |
| Is telemetry being lost? | `queue.lost.items` rises, or `permanent` appears in `receiver.request.items` |
| Are senders being turned away? | `retryable` in `receiver.request.items`, and `admission.rejected` |
| Does the destination keep up? | `queue.bytes` approaches the [queue capacity](delivery.md#capacity), or `export.duration` grows |
| Why does telemetry arrive late? | `queue.wait.duration` is the time in the queue, and `export.duration` the time on the wire |
| Is the destination failing? | `retryable` or `permanent` in `export.items`, and `export.retries` |
| How long does a sender wait? | `receiver.request.duration`. With a queue it ends when the request is queued. Without one it includes the export |

Keep these limits in mind when you compare numbers:

- **Redelivery repeats items.** An item that the queue exports again counts in `export.items` each time. Leave out `retryable` to count only final results.
- **Received and exported items can differ.** The filter drops items, which `processor.dropped.items` counts. Your own processors can drop items too, connectors derive new ones, and each exporter in a fan-out counts its own.
- **Unread requests have no items.** A request that is refused at admission, malformed, or too large is not in `receiver.request.items`.
- **Application inputs report nothing.** The code that submits a batch gets its result directly.

## Write another adapter

To report to something other than OpenTelemetry, implement `GatewayMetrics`. It creates counters, duration histograms, and gauges for the components that ask for them. The [`LoggingGatewayMetrics` sample](../otlp4j-samples/src/main/java/dev/nthings/otlp4j/samples/LoggingGatewayMetrics.java) is a complete implementation.

- An instrument is identified by its name and its attributes together. Two components, or two signals of one component, ask for the same name with different attributes.
- Calls come from receiver, delivery, and exporter threads at the same time, so an implementation must be thread-safe and must not block.
- A gauge is sampled until its component closes the registration that `gauge` returned.

Your own components can report too. Each factory receives the installed implementation through its `CreateContext`; see [Implement a component](public-api.md#implement-a-component).
