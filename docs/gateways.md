# Gateway graphs

Use `Gateway.builder()` to connect receivers, processors, exporters, and connectors in several telemetry pipelines. A gateway can accept network traffic, application submissions, or both.

## Receive and forward OTLP

This gateway listens on any free localhost port and forwards traces and logs to an OTLP/gRPC destination on localhost port 4317. Start the destination before you send data to the gateway.

```java
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpReceiver;

var gateway = Gateway.builder();
var receiver = gateway.receiver(OtlpReceiver.grpc().withAnyPort());
var backend = gateway.exporter(OtlpExporter.grpc("http://localhost:4317"));
gateway.traces().from(receiver).filter(data -> !data.isEmpty()).to(backend);
gateway.logs().from(receiver).to(backend);

try (var running = gateway.start()) {
    System.out.println("Send OTLP/gRPC to localhost:" + running.port(receiver));
    // Keep the gateway open while the application serves traffic.
}
```

A serving application keeps the block open for as long as it serves. Use the [self-contained sample](../otlp4j-samples/README.md) to send data through a complete gateway and backend.

## Wire components

Registering a component returns a handle, and pipelines are wired from handles. The compiler therefore rejects a component in a position it cannot take, or on a signal it does not carry:

| Registration         | Handle                  | Use it in                                                        |
| -------------------- | ----------------------- | ---------------------------------------------------------------- |
| `receiver(factory)`  | `ReceiverHandle`        | `from(...)`, for any signal                                      |
| `input(signal)`      | `InputHandle<T>`        | `from(...)`, for its signal                                      |
| `exporter(factory)`  | `ExporterHandle`        | `to(...)`, for any signal                                        |
| `connector(factory)` | `ConnectorHandle<I, O>` | `to(...)` for the signal `I`, and `from(...)` for the signal `O` |

`traces()`, `metrics()`, `logs()`, and `profiles()` each add a pipeline. Between `from` and `to` it takes the stages of a [typed pipeline](pipelines.md#assemble-a-pipeline): `filter`, `map`, and `via`. Processors need no registration, because each belongs to one pipeline.

**Several sources or exporters.** Pass several handles to `from` or `to`, or call them again. An exporter that only one pipeline uses can go straight into `to(factory)`.

**Shared exporters.** Pipelines that end in the same handle share one exporter. An `OtlpExporter` then has one set of connections, and one [queue](queues.md) for each signal, so a destination that is down holds back only its own queues. When two pipelines of one signal bring the same payload to an exporter without a processor in between, the exporter receives it once.

**Separate exporters.** Register an exporter for each endpoint or policy.

An exporter does not pass on the headers of the client. To tell the destination which tenant sent the telemetry, [forward the header](exporting.md#forward-client-headers) that names it.

### Names and ids

Metrics, logs, spans, and queues on disk identify a component by its id. The id is the type of the component, followed by its name if it has one:

| Component                                             | Id                                          |
| ----------------------------------------------------- | ------------------------------------------- |
| `gateway.exporter(OtlpExporter.grpc())`               | `otlp`                                      |
| `gateway.exporter("archive", OtlpExporter.http(url))` | `otlp/archive`                              |
| `gateway.traces().via(MemoryLimiter.defaults())`      | `memory_limiter/traces`, after the pipeline |
| `gateway.traces("eu").to(OtlpExporter.grpc(url))`     | `otlp/traces/eu`, after the pipeline        |
| `gateway.input(Signal.LOGS)`                          | `input/logs`                                |

A second component of the same kind and type needs a name. The same holds for pipelines: `traces("eu")` adds a second pipeline for traces. A receiver and an exporter may have the same id.

## Submit inside the JVM

Register an input for telemetry that the application itself produces. This example adds a pipeline to a `gateway` with a registered `backend`, and submits an existing trace `batch`:

```java
import dev.nthings.otlp4j.core.signal.Signal;

var application = gateway.input(Signal.TRACES);
gateway.traces("application").from(application).to(backend);

try (var running = gateway.start()) {
    System.out.println(running.input(application).submit(batch));
}
```

The input accepts only batches of its signal, and works while the gateway runs. To connect OpenTelemetry instrumentation to it, see [SDK integration](sdk-integration.md).

## Derive another signal

A connector ends a pipeline of one signal and feeds a pipeline of another. For example, the span metrics connector derives request rates, errors, and durations from spans:

```mermaid
flowchart LR
    Input[Receiver] --> Process[Trace processors]
    Process --> TraceOut[Exporter]
    Process --> Derive[Span metrics connector]
    Derive --> Metrics[Metrics pipeline]
    Metrics --> MetricOut[Exporter]
```

With the `receiver` and `backend` of the first example:

```java
import dev.nthings.otlp4j.components.connector.SpanMetrics;

var spanMetrics = gateway.connector(SpanMetrics.defaults());
gateway.traces().from(receiver).to(backend, spanMetrics);
gateway.metrics().from(spanMetrics).to(backend);
```

See [Span metrics](components.md#span-metrics) for the meaning of the metrics, their settings, and their limits. [Delivery](delivery.md#fan-out-results) explains how the answers of several destinations combine.

## Validate and inspect a graph

`build()` and `start()` check what the types cannot express before they create any component: every pipeline has a source and a destination, every receiver and exporter supports its signals, every component is used, and connectors form no cycle. A `GraphValidationException` carries every problem found, not only the first.

An application that reads gateways from a configuration format of its own drives the same builder. It registers each configured component, keeps the handles by name, and wires the pipelines from them. `pipeline(signal)` adds a pipeline for a signal that is known only at run time.

A running gateway tells you:

- `port(receiver)`: the port that a receiver listens on, which `withAnyPort()` leaves open until then.
- `toGraphviz()`: every path a payload can take, as a Graphviz digraph.

For timeouts and the order in which components start and stop, see [Delivery and lifecycle](delivery.md#lifecycle-and-deadlines).
