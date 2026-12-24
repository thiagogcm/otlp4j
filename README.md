# otlp4j

otlp4j is a Java 25 library for receiving, processing, and exporting [OpenTelemetry Protocol (OTLP)](https://opentelemetry.io/docs/specs/otlp/) telemetry inside a JVM. Use it to embed telemetry policy in an application, build a custom gateway, or exercise telemetry flows in tests.

Applications work with typed, immutable batches of traces, metrics, logs, and profiles. You can filter and transform batches in Java, queue and batch exports, forward to several destinations, or connect pipelines to derive another signal. The bundled transport receives and exports OTLP over gRPC and HTTP with binary protobuf, and also receives OTLP/JSON over HTTP.

```mermaid
flowchart LR
    Application[Java application] --> Processing[otlp4j pipeline]
    SDK[OpenTelemetry Java SDK] --> Bridge[SDK adapter]
    Bridge --> Processing
    Producers[OTLP producers] --> Receiver[OTLP receiver]
    Receiver --> Processing
    Processing --> Exporter[OTLP exporter]
    Exporter --> Destination[Collector or backend]
```

This gateway receives traces over gRPC, masks a user identifier, and forwards the traces to a Collector:

```java
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpReceiver;

var gateway = Gateway.builder();
var receiver = gateway.receiver(OtlpReceiver.grpc());
gateway.traces()
        .from(receiver)
        .map(data -> data.mapSpans(span ->
                span.mapAttributes(attributes -> attributes.replace("enduser.id", "***"))))
        .to(OtlpExporter.grpc("http://collector:4317"));

try (var running = gateway.start()) {
    // Serve until the application stops.
}
```

Use `Gateway` for network receivers, several pipelines, or connectors between signals. For one signal that the application submits itself, [`Pipeline`](docs/pipelines.md) needs less wiring.

The project is experimental (`0.1.0-SNAPSHOT`). See [project scope and limits](docs/project.md) before adopting it.

## Start here

[Build your first pipeline](docs/getting-started.md) with a complete example that needs no external collector. To exercise real OTLP traffic immediately, run the self-contained sample from the repository root:

```sh
./mvnw -B -pl otlp4j-samples -am test \
  -Dtest=OtlpE2eDemoTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

The sample redacts a user identifier, enriches resource attributes, filters spans, and exports traces and derived metrics. See [sample scenarios](otlp4j-samples/README.md) for the expected output. To run a gateway in front of an OpenTelemetry Collector and query the stored signals, use the [Docker Compose project](otlp4j-samples/compose/README.md).

## Find the guide you need

**Decide and start**

| Task                                         | Guide                                                                                   |
| -------------------------------------------- | --------------------------------------------------------------------------------------- |
| Decide whether to embed otlp4j               | [Project scope](docs/project.md) and [SDK and Collector comparison](docs/comparison.md) |
| Install dependencies and run a first example | [Getting started](docs/getting-started.md)                                              |

**Build a pipeline or gateway**

| Task                                                              | Guide                                      |
| ----------------------------------------------------------------- | ------------------------------------------ |
| Filter, transform, or export one signal                           | [Typed pipelines](docs/pipelines.md)       |
| Receive OTLP, share components, or connect signals                | [Gateway graphs](docs/gateways.md)         |
| Configure memory limiting, routing, or metrics derived from spans | [Built-in components](docs/components.md)  |
| Keep only some of the traces                                      | [Sampling traces](docs/sampling.md)        |
| Construct or inspect telemetry batches                            | [Domain model](docs/model.md)              |
| Connect OpenTelemetry Java instrumentation                        | [SDK integration](docs/sdk-integration.md) |

**Exchange telemetry**

| Task                                                   | Guide                                      |
| ------------------------------------------------------ | ------------------------------------------ |
| Choose a protocol and configure TLS                    | [OTLP transport](docs/transport.md)        |
| Limit what a receiver accepts, and see what it answers | [Receiving OTLP](docs/receiving.md)        |
| Configure endpoints, headers, compression, or retries  | [Exporting OTLP](docs/exporting.md)        |
| Size, batch, and persist queues                        | [Exporter queues](docs/queues.md)          |
| Interpret results, flush reports, and shutdown         | [Delivery and lifecycle](docs/delivery.md) |

**Operate**

| Task                                                           | Guide                                                                            |
| -------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| Investigate a problem, and send metrics and spans to a backend | [Observe a gateway](docs/observability.md)                                       |
| Look up a metric, a span attribute, or a log level             | [Metrics](docs/metrics.md), [tracing](docs/tracing.md), and [logs](docs/logs.md) |

**Extend and contribute**

| Task                                         | Guide                                 |
| -------------------------------------------- | ------------------------------------- |
| Write a component or a monitoring adapter    | [Extending otlp4j](docs/extending.md) |
| Find a public type                           | [Public API map](docs/public-api.md)  |
| Understand modules and the path of a request | [Architecture](docs/architecture.md)  |
| Build, test, or measure changes              | [Development](docs/development.md)    |
