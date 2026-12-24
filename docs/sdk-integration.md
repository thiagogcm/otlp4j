# OpenTelemetry Java SDK integration

Add `otlp4j-opentelemetry` when OpenTelemetry Java instrumentation should feed an otlp4j input directly. The adapters implement the SDK's exporter interfaces and snapshot SDK data into immutable domain batches. This avoids a local encode, network, and decode hop.

To send a gateway's own metrics and spans to OpenTelemetry instead, see [Observe a gateway](observability.md).

The bridge targets the SDK version pinned by the build, currently `1.69.1`. The model, core, service, and transport do not depend on the official SDK. Continue using the SDK for instrumentation, propagation, sampling, and metric aggregation.

## Select an adapter

| Entry point                           | Input type                     | SDK interface       |
| ------------------------------------- | ------------------------------ | ------------------- |
| `SdkExporters.spans(input)`           | `TelemetryInput<TracesData>`   | `SpanExporter`      |
| `SdkExporters.metrics(input)`         | `TelemetryInput<MetricsData>`  | `MetricExporter`    |
| `SdkExporters.logs(input)`            | `TelemetryInput<LogsData>`     | `LogRecordExporter` |
| `SdkProfileExporters.profiles(input)` | `TelemetryInput<ProfilesData>` | `ProfileExporter`   |

The profiles adapter is experimental. Its interface comes from `io.opentelemetry:opentelemetry-sdk-profiles`, an alpha artifact outside the SDK's stable BOM. The bridge treats it as optional, so add the `-alpha` release matching the SDK to use this adapter, and require its `sdk.profiles` module in a JPMS application. The other adapters do not need it.

The SDK has no profiles provider, so call the exporter directly from your profiler integration. Each `ProfileData` resolves against its own dictionary, so one export can mix profiles from different dictionaries.

## Connect a trace provider

The following code sends a completed SDK span through an otlp4j trace pipeline to a running OTLP/gRPC destination on localhost. It closes the provider before the pipeline.

```java
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.transport.OtlpExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

try (var traces = Pipeline.traces().to(OtlpExporter.grpc("http://localhost:4317")).start();
        var provider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(SdkExporters.spans(traces)))
                .build()) {
    var span = provider.get("checkout").spanBuilder("checkout").startSpan();
    span.end();
}
```

`SimpleSpanProcessor` keeps the example small. Select SDK processing and export scheduling according to your application requirements. The bridge itself adds no buffer; an OTLP exporter behind it [batches in its queue](queues.md#batching).

## Configure metric temporality

`SdkExporters.metrics(input)` requests cumulative aggregation temporality. Use the overload accepting the SDK's `AggregationTemporalitySelector` when a different policy is required:

```java
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;

// metricsInput is a running TelemetryInput<MetricsData>.
var exporter = SdkExporters.metrics(
        metricsInput, AggregationTemporalitySelector.deltaPreferred());
```

The SDK performs the aggregation. The adapter reports the temporality selector and maps the data supplied by the SDK; it does not convert cumulative data to delta after export.

## Ownership and results

The adapter borrows its `TelemetryInput`. It neither starts nor closes that input. Start the pipeline or gateway before instrumentation exports, and keep it running until the provider has shut down. In a `try` statement, declare the provider after the pipeline, as the example does.

| Adapter event                          | Behavior                                                                     |
| -------------------------------------- | ---------------------------------------------------------------------------- |
| Export returns `Accepted` or `Partial` | SDK export reports success; partial delivery remains terminal                |
| Export returns `Rejected`              | SDK export reports failure                                                   |
| Export throws                          | SDK export reports failure                                                   |
| `flush()`                              | Flush the input with a ten-second budget; fail if the report is unsuccessful |
| `shutdown()`                           | Stop accepting exports, then flush, which waits for the outstanding ones     |

Shutdown is idempotent and preserves its result. The adapter submits and flushes on virtual threads, so no call blocks the SDK. A custom input must implement the `flush(timeout)` contract: wait for the batches submitted before the call, and return or throw within the timeout. An exporter queue acknowledges on admission, so SDK export reports success at that point and input flush reports later losses. The [OTLP exporter queues by default](queues.md).

The direct adapter callback maps partial success to SDK success to avoid replaying accepted items. See [Delivery and lifecycle](delivery.md) for the detailed domain outcomes.

## Mapping boundaries

Adapters preserve the exporter data exposed by the targeted SDK, including resource and scope grouping, schema URLs, span events and links, metric points and exemplars, and log bodies. Mutable collections and byte values are copied before submission; span and link remote-context bits are preserved.

Some OTLP fields are not exposed by those SDK exporter interfaces:

| OTLP field                                  | Emitted model value |
| ------------------------------------------- | ------------------- |
| Span type                                   | Empty               |
| Metric point flags                          | Zero                |
| Exponential-histogram zero threshold        | Zero                |
| Resource and scope dropped-attribute counts | Zero                |
| Metric metadata                             | Empty attributes    |

These defaults describe SDK-to-model adaptation. OTLP network payloads use the separate [codec boundary](architecture.md#payloads-and-wire-fidelity).
