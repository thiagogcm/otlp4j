# Gateway graphs

Use `Gateway.builder()` to assemble named receivers, processors, exporters, and connectors into several telemetry pipelines. A gateway can accept network traffic, application submissions, or both.

## Receive and forward OTLP

This graph listens on an ephemeral localhost port and forwards traces to an OTLP/gRPC destination on localhost port 4317. Start the destination before sending data to the gateway.

```java
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;

var graph = Gateway.builder();
var receiver = graph.receiver(
        ComponentId.parse("in"),
        new OtlpReceiverFactory(),
        OtlpReceiverConfig.builder().ephemeralPort().build());
var output = graph.exporter(
        ComponentId.parse("out"),
        new OtlpExporterFactory(),
        OtlpExporterConfig.defaults());
graph.pipeline(PipelineId.of(TRACES), path -> path.from(receiver).to(output));

try (var runtime = graph.build()) {
    runtime.start();
    int port = runtime.boundPort(receiver.id()).orElseThrow();
    System.out.println("Send OTLP/gRPC traces to localhost:" + port);
    // Keep the runtime open while the application serves traffic.
}
```

The block illustrates ownership and port lookup. A serving application must keep the block open for its serving lifetime. Use the [self-contained sample](../otlp4j-samples/README.md) to send data through a complete gateway and backend.

## Wire named components

Registration returns handles tied to the builder that created them. Handles are the only way to wire a pipeline, so a pipeline cannot name a component that is not registered or use one in the wrong position:

| Registration | Returned handle | Pipeline position |
| --- | --- | --- |
| `receiver(id, factory, config)` | `ReceiverHandle` | `from(...)` |
| `input(id, signal)` | `InputHandle<T>`, a `ReceiverHandle` | `from(...)` |
| `processor(id, factory, config)` | `ProcessorHandle` | `via(...)` |
| `exporter(id, factory, config)` | `ExporterHandle` | `to(...)` |
| `connector(id, factory, config)` | `ConnectorHandle` | `to(...)` in the source signal; `from(...)` in the destination signal |

Factory registrations also accept an overload that uses `defaultConfig()`. IDs are unique within each component kind. A receiver and exporter can have the same ID; use `runtime.component(kind, id)` to disambiguate lookup.

In each pipeline block, call `from`, `via`, and `to` at most once. Pass several handles in one call for multiple sources, an ordered processor chain, or multiple terminals. Omit `via` when no processor is needed.

Multiple pipelines can share a receiver or exporter registration. An exporter that two pipelines of one signal reach without a processor in between receives each payload once. A processor handle used in several pipelines gets one processor instance per pipeline. The OTLP exporter shares one underlying client across its signal facets and releases it after the last facet shuts down. Each facet has its own [queue](delivery.md#exporter-queues) in front of that client, so a registration has one queue per signal, and a destination that is down holds back only its own queues. Use separate registrations when endpoints or policies must differ, and `noQueue()` on the exporter config when a downstream failure must reach the sender synchronously.

An exporter sends none of the client's headers on by default. To tell the destination which tenant sent the telemetry, [forward the header](transport.md#forward-client-headers) that names it.

## Submit inside the JVM

Declare an application input before wiring the graph. This example uses an existing `graph`, `output`, and trace `batch`:

```java
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;

var application = graph.input(ComponentId.parse("application"), TRACES);
graph.pipeline(PipelineId.of(TRACES, "application"),
        path -> path.from(application).to(output));

try (var runtime = graph.build()) {
    runtime.start();
    var input = runtime.input(application);
    var result = input.submit(batch).toCompletableFuture().join();
    System.out.println(result);
}
```

The runtime owns the resolved input. Use it while that runtime is running. A handle from another builder is rejected, and the generic input type prevents submitting a different signal's batch.

## Derive another signal

A connector terminates one signal pipeline and becomes the source of another. For example, the span metrics connector derives request rates, errors, and durations from spans:

```mermaid
flowchart LR
    Input[Trace receiver] --> Process[Trace processors]
    Process --> TraceOut[Trace exporter]
    Process --> Derive[Span metrics connector]
    Derive --> Metrics[Metrics pipeline]
    Metrics --> MetricOut[Metric exporter]
```

With the `graph`, `receiver`, and `output` registrations from the first example, replace the trace pipeline definition with this wiring before building:

```java
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.components.connector.SpanMetricsConnectorFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;

var spanMetrics = graph.connector(ComponentId.parse("span_metrics"), new SpanMetricsConnectorFactory());
graph.pipeline(PipelineId.of(TRACES), path -> path.from(receiver).to(output, spanMetrics));
graph.pipeline(PipelineId.of(METRICS), path -> path.from(spanMetrics).to(output));
```

See [Span metrics](components.md#span-metrics) for the metrics' meaning, settings, and limitations. [Delivery](delivery.md#fan-out-results) explains how branch results combine.

## Validate and inspect a graph

The handle types check component kinds at compile time, and wiring rejects a handle from another builder. `build()` validates what the types cannot express before creating any component: endpoint presence, supported signals, connector usage and pairs, unreferenced components, and connector cycles. `GraphValidationException` carries every diagnostic of a rejected gateway.

An application that assembles a gateway from its own configuration format drives the same builder: register each configured component, keep the returned handles by name, and wire each configured pipeline from them.

After build, `runtime.describe()` renders every hop a payload can take as a Graphviz digraph, `component(...)` finds registered components, and `boundPort(id)` finds a receiver's assigned port. Lifecycle ordering and budgets are documented in [Delivery and lifecycle](delivery.md#lifecycle-and-deadlines).
