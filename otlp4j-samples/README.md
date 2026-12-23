# Sample scenarios

The samples demonstrate application code using the public model, service, transport, and component APIs. They do not import generated protobuf messages or gRPC stubs.

| Example | Demonstrates | External destination |
| --- | --- | --- |
| [EmbeddedPipelineDemo](src/main/java/dev/nthings/otlp4j/samples/EmbeddedPipelineDemo.java) | A typed trace pipeline with empty-batch filtering, identifier redaction, and OTLP/gRPC export | Required when running its `main` method |
| [OtlpE2eDemo](src/main/java/dev/nthings/otlp4j/samples/OtlpE2eDemo.java) | A gateway, resource filtering, fan-out, and a traces-to-metrics connector across two OTLP/gRPC hops | None; the sample starts its own backend |
| [CollectorDemo](src/main/java/dev/nthings/otlp4j/samples/CollectorDemo.java) | A gateway with continuous traffic of every signal, and with its own metrics and spans, in front of an OpenTelemetry Collector and ClickHouse | [Docker Compose project](compose/README.md) |
| [LoggingGatewayMetrics](src/main/java/dev/nthings/otlp4j/samples/LoggingGatewayMetrics.java) | A [metrics adapter](../docs/extending.md#report-to-another-monitoring-system) that logs | None |

For a complete introductory program, use [Getting started](../docs/getting-started.md). For pipeline assembly, use [Typed pipelines](../docs/pipelines.md).

## Embedded pipeline

`EmbeddedPipelineDemo.main` reads `OTEL_EXPORTER_OTLP_ENDPOINT`, defaulting to `http://localhost:4317`, and selects the gRPC exporter explicitly. Start a compatible destination before running it. The endpoint variable alone does not select HTTP export.

Its tests supply local destinations and verify the behavior without requiring an external service:

```sh
./mvnw -B -pl otlp4j-samples -am test \
  -Dtest=EmbeddedPipelineDemoTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

## End-to-end gateway

The client submits one request with spans from two services: five from `checkout` (three `SERVER` and two `INTERNAL`) and two `SERVER` spans from `synthetic-monitor`. The gateway's [built-in filter](../docs/components.md#filtering-and-routing) drops the monitor's resource group. The gateway then adds resource metadata, redacts a span attribute, retains only server spans, and fans out to trace export and the [span metrics connector](../docs/components.md#span-metrics). The connector emits into a separate metrics pipeline.

```mermaid
sequenceDiagram
    participant Runner
    participant Client
    participant Gateway
    participant Backend
    Client->>Gateway: Export seven spans from two services over OTLP/gRPC
    Gateway->>Gateway: Drop one service, enrich, redact, keep three spans, queue
    Gateway-->>Client: Accepted ownership
    Runner->>Gateway: Shut down and drain
    par Forward traces
        Gateway->>Backend: Export three spans
        Backend-->>Gateway: Accepted
    and Emit derived metrics
        Gateway->>Backend: Export metrics of three calls
        Backend-->>Gateway: Accepted
    end
    Gateway-->>Runner: Drained
```

The exporter's [batch timeout](../docs/queues.md#batching) can also start delivery before shutdown. The sequence emphasizes that queued acceptance precedes confirmed downstream delivery; see [Delivery and lifecycle](../docs/delivery.md).

Both gateway and backend receivers use ephemeral localhost ports. The test checks:

| Backend value                                      | Expected |
| -------------------------------------------------- | -------- |
| Retained spans                                     | 3        |
| Resource `deployment.environment`                  | `demo`   |
| Span `enduser.id`                                  | `***`    |
| Metric `traces.span.metrics.calls`, all operations | 3        |

Run it from the repository root:

```sh
./mvnw -B -pl otlp4j-samples -am test \
  -Dtest=OtlpE2eDemoTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

For optional native-image packaging and toolchain requirements, see [Development](../docs/development.md#optional-builds).
