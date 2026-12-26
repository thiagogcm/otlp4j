# Architecture

otlp4j combines a protocol-neutral processing runtime with bundled OTLP transport and codecs. Applications assemble the components they need; receiving network traffic is optional.

## Modules

Public library modules use the JPMS name `dev.nthings.otlp4j.<suffix>`, where the suffix is the artifact name without `otlp4j-`.

| Module                 | Responsibility                                                                                    | Application use                                                               |
| ---------------------- | ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| `otlp4j-model`         | Immutable telemetry records and common values                                                     | Construct and inspect batches                                                 |
| `otlp4j-core`          | Typed signals, payloads, contexts, results, policies, the delivery queue, and component contracts | Implement processing and extensions                                           |
| `otlp4j-service`       | Pipeline and gateway builders, validation, and lifecycle                                          | Assemble and own processing runtimes                                          |
| `otlp4j-transport`     | OTLP receivers and exporters                                                                      | Exchange telemetry over gRPC or HTTP                                          |
| `otlp4j-components`    | Built-in processors and the span metrics connector                                                | Add configured processing stages                                              |
| `otlp4j-opentelemetry` | Adapters for the official Java SDK's exporters, and for the metrics and spans of a gateway        | Feed local inputs from instrumentation; [observe a gateway](observability.md) |
| `otlp4j-codec`         | Conversion between the model and OTLP in protobuf or JSON, and wire-payload reuse                 | Internal implementation dependency                                            |
| `otlp4j-proto`         | Generated protobuf messages and gRPC services                                                     | Reference in the tests of the other modules                                   |
| `otlp4j-samples`       | Runnable examples and their tests                                                                 | Learn and exercise complete flows                                             |
| `otlp4j-testing`       | Telemetry fixtures, TLS certificates, and recording metrics                                       | Repository test support                                                       |
| `otlp4j-conformance`   | Tests of whole gateways and exporters against other OTLP clients and servers                      | Verify wire behavior, on the JVM and as a native image                        |
| `otlp4j-coverage`      | Aggregate JaCoCo reporting                                                                        | Inspect test coverage                                                         |
| `otlp4j-benchmarks`    | JMH marshalling and network-flow measurements                                                     | Optional `bench` profile                                                      |

## Dependency direction

This diagram shows the main library dependencies. An arrow means "depends on"; the application chooses and wires factories rather than the service module depending on each implementation.

```mermaid
flowchart TD
    Application --> Service[service]
    Application --> Components[components]
    Application --> Transport[transport]
    Application --> Bridge[opentelemetry]
    Service --> Core[core]
    Components --> Core
    Transport --> Core
    Transport --> Codec[codec]
    Bridge --> Core
    Bridge --> SDK[OpenTelemetry Java SDK]
    Codec --> Core
    Core --> Model[model]
    Codec --> Model
```

The model and core have no network, service, or official SDK dependency. The service depends only on core. The codec reads and writes the wire format of protobuf itself, so no module needs the protobuf library at run time. The tests compare the codec with that library and with the classes it generates from the OTLP schema, which `otlp4j-proto` holds. Every module that runs components logs through SLF4J, the one third-party library that core and service need at run time.

## Composition and execution

`Pipeline<T>` has a typed application input and an ordered chain of processors that ends in one or more exporters. It is a gateway with one pipeline.

`Gateway.builder()` adds receivers, connectors, and multiple pipelines. A receiver can feed several paths, exporters can be shared, and a connector can carry data from one signal pipeline to another.

Every pipeline is a chain from its sources, through its processors, to its sinks, and pipelines meet only at the components they share. The builder therefore compiles pipelines directly: it orders them by their connector dependencies, rejects a connector cycle, and builds each chain from its sinks back to its head, so every component is created after everything downstream of it. That creation order is the start order, and its reverse is the flush and shutdown order. Validation happens before component construction.

Factories create components for one signal at a time. A processor and a connector get what comes after them when they are created, and a receiver gets the consumers of all its signals. The exporters that one factory creates for several signals share their connections.

For wiring examples, use [Pipelines](pipelines.md) and [Gateways](gateways.md). For ordering, rollback, and ownership, use [Delivery and lifecycle](delivery.md).

## The path of a request

This diagram follows a request through a gateway that receives and exports OTLP. The names are those of the classes that do each step:

```mermaid
sequenceDiagram
    participant Sender
    participant Server as GrpcServer or HttpServer
    participant Endpoint as ExportEndpoint
    participant Chain as Processors
    participant Queue as QueuedExporter
    participant Client as ExportClient
    participant Destination
    Sender->>Server: Encoded request
    Server->>Endpoint: Headers and body
    Endpoint->>Endpoint: Admit and decode
    Endpoint->>Chain: consume(context, payload)
    Chain->>Queue: consume(context, payload)
    Queue-->>Sender: Accepted, once queued
    Queue->>Client: Merged request, from a worker
    loop Until settled or out of time
        Client->>Destination: Attempt
        Destination-->>Client: Answer
    end
    Client-->>Queue: DeliveryResult
```

Each step belongs to one package, which knows nothing of the steps around it but their contracts:

| Step                                                    | Package                     | Starting point                                                      |
| ------------------------------------------------------- | --------------------------- | ------------------------------------------------------------------- |
| Speak the protocol to senders                           | `transport.internal.server` | `WireServer`, with one implementation per protocol                  |
| Admit, decode, and answer                               | `transport.internal.server` | `ExportEndpoint`, which both protocols share                        |
| Convert between protobuf or JSON and the model          | `codec`                     | `ExportRequests`                                                    |
| Validate the graph, create its components, and run them | `service`                   | `GraphValidator`, `GraphAssembler`, `Gateway`                       |
| Queue, batch, and redeliver                             | `core.delivery`             | `DeliveryQueue`, which coordinates the other classes of the package |
| Keep queued payloads in memory or on disk               | `core.delivery.storage`     | `QueueStorage`                                                      |
| Refuse what an OTLP exporter can never send             | `transport.internal.queue`  | `EncodingExporter`                                                  |
| Send, and retry on the wire                             | `transport.internal.client` | `ExportClient`, over a `Wire` per protocol                          |

Transport uses grpc-java for OTLP/gRPC and Netty for OTLP/HTTP. Neither appears in the public configuration or the consumer contracts. Virtual threads run received requests, lifecycle calls, and delivery workers, so a consumer may block without stalling a connection.

## Payloads and wire fidelity

`Payload<T>` is the consumer boundary. It exposes a signal, domain data, item count, and the attributes of its resources. Applications work with that contract and the [immutable model](model.md), without generated messages.

The receiver checks that a request is well formed and counts its items without building objects for them, and the payload keeps the bytes that arrived. Metadata routing reads the resource attributes from those bytes, and forwarding sends them on. The domain batch is built when a component first asks for it, or when a [filter](components.md#filtering-and-routing) must drop some of a payload's resource groups. JSON is translated to protobuf on arrival, and a request that contains one message in several parts, which protobuf allows but few encoders write, is rewritten with the parts put together.

A transform that returns a different batch replaces the domain data and causes encoding of that replacement. A transform that returns the batch it received leaves the payload and its bytes in place; the model's [item operations](model.md#select-and-replace-items) do so when they change nothing. Domain conversion preserves modeled fields; it does not expose arbitrary unknown protobuf fields. Forwarding an unchanged payload retains them.

The OTLP exporter encodes a payload before queueing it, unless it has its bytes already, and drops the domain batch. The exporter queue then works on encoded bytes:

| Operation                               | Traces, metrics, and logs                                                                                     | Profiles                                      |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| Merge payloads into a request           | Concatenate the encoded requests, which protobuf defines as merging them. Unknown fields are kept             | Decode, merge, and encode with one dictionary |
| Split a payload above the size limit    | Divide the encoded resource groups. Only a group above the limit is decoded, split, and encoded in parts      | Decode, split, and encode each part           |
| Keep a payload on disk, when configured | Write and read the same bytes                                                                                 | The same                                      |
| Redeliver a request                     | Send the same bytes                                                                                           | The same                                      |

Profiles follow the same rules outside the queue, with one more step in each conversion: decoding resolves references into the request's shared dictionary, and encoding builds a new dictionary for the batch. See [Profiles](model.md#profiles).

## JPMS encapsulation

The codec is exported only to the transport. Applications cannot use it.

The optional SDK bridge exports the official SDK interfaces that appear in its public adapter signatures. Applications that do not use the bridge do not need those SDK dependencies.

Some implementation dependencies are automatic modules, including dependencies of the transport and the SDK bridge. JPMS encapsulation therefore does not imply that a complete runtime image can be built with `jlink`. The model, core, and service modules add none. The sample's GraalVM native-image profile is a separate packaging path; see [Development](development.md#optional-builds).

## Extension and visibility boundaries

New receiver, processor, exporter, and connector factories implement the core contracts. The gateway builder assembles them without requiring a transport-specific implementation. A factory holds the settings of its components as an immutable value; delivery outcomes use core result types. To write one, see [Extending otlp4j](extending.md).

An exporter factory wraps its exporter in the core `QueuedExporter` for an acknowledge-on-enqueue queue with batching, redelivery, and optional persistence, as the OTLP exporter factory does; see [Exporter queues](queues.md). The owner supplies a codec that encodes payloads, which keeps core free of protobuf. The queue weighs and holds them as that encoding, in memory as on disk.

`GatewayMetrics` and `GatewayTracing` let components report on themselves without choosing a monitoring backend, and do nothing by default. The `otlp4j-opentelemetry` module implements both with the OpenTelemetry API, so core and transport do not depend on it. A `TraceContext` travels in the `ConsumeContext` and through the queue, which is how the span of an export finds the requests it carries.
