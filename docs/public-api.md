# Public API map

Use this page to locate public types and extension contracts. Task-oriented examples live in the linked guides; method-level reference is generated from source during [verification](development.md#build-and-check).

Public library modules use explicit JPMS exports. Reference types are non-null by default in packages marked `@NullMarked`; exceptions use explicit nullable annotations. Generated protocol classes are covered by the [internal module boundary](architecture.md#jpms-encapsulation).

## Entry points

| Need | Main public types | Guide |
| --- | --- | --- |
| One in-process signal flow | `Pipeline<T>`, `Pipeline.Builder<T>` | [Pipelines](pipelines.md) |
| Several component paths | `Gateway`, `GatewayBuilder`, `PipelineBuilder`, `GatewayRuntime` | [Gateways](gateways.md) |
| Typed component references | `ComponentHandle` and its kinds: `ReceiverHandle`, `InputHandle<T>`, `ProcessorHandle`, `ExporterHandle`, `ConnectorHandle` | [Gateway wiring](gateways.md#wire-named-components) |
| Lifecycle budgets | `ServiceOptions` | [Lifecycle and deadlines](delivery.md#lifecycle-and-deadlines) |
| Graph diagnostics | `GraphValidationException`, `Diagnostic`, `DiagnosticCode` in `service.validation` | [Gateway validation](gateways.md#validate-and-inspect-a-graph) |
| Standalone wire ownership | `OtlpReceiver`, `OtlpExporter` | [Owned transports](transport.md#owned-transports) |
| Graph wire components | `OtlpReceiverFactory`, `OtlpExporterFactory`, `OtlpProtocol` | [Transport](transport.md) |
| SDK exporter adaptation | `SdkExporters` | [SDK integration](sdk-integration.md) |
| Telemetry values | Types in `dev.nthings.otlp4j.model` | [Domain model](model.md) |

Service builders, handles, options, and runtimes are in `dev.nthings.otlp4j.service`. Transport types are in `.transport`; SDK adapters are in `.opentelemetry`.

## Core contracts

All packages below have the prefix `dev.nthings.otlp4j.core`.

| Package | Main types | Responsibility |
| --- | --- | --- |
| `.signal` | `SignalDescriptor<T>`, `SignalPair<I, O>`, `Payload<T>`, `RoutingMetadata`, `PayloadSizer`, `PayloadCodec<T>` | Signal identity, batch views, and payload weight and storage |
| `.consumer` | `SignalConsumer<T>`, `SignalConsumers`, `TelemetryInput<T>` | Delivery callbacks and application input |
| `.consumer` | `ConsumeContext`, `RequestContext`, `ClientMetadata`, `Deadline` | Request metadata, time budget, cancellation |
| `.component` | `Component`, `Receiver`, `Processor<T>`, `Exporter<T>`, `Connector<I>` | Lifecycle and processing components |
| `.component` | Component factories, `ComponentConfig`, `ComponentId`, `ComponentKind` | Construction, configuration, identity |
| `.component` | `ComponentContext`, `CreateContext`, `FlushContext`, `ShutdownContext`, `SignalSupport`, `NetworkBound` | Runtime context and capabilities |
| `.result` | `DeliveryResult`, `Disposition`, `DeliveryReason`, `Provenance`, `FlushReport`, `LossLedger` | Delivery and drain outcomes |
| `.policy` | `BatchPolicy`, `DeliveryQueuePolicy`, `PersistencePolicy`, `OverflowPolicy`, `RetryPolicy`, `RedeliveryPolicy`, `BackoffPolicy`, `TimeoutPolicy` | Immutable policy values |
| `.delivery` | `QueuedExporter<T>`, `QueueObserver` | Decorator that gives an exporter a byte-bounded queue with batching, optional redelivery, and optional persistence, and the observer of its losses, refusals, restarts, and size |
| `.pipeline` | `PipelineId` | Signal and optional pipeline name |
| `.telemetry` | `GatewayMetrics` | Counters and gauges for component health |

`SignalDescriptor` has four fixed descriptors with generic batch types. A `SignalPair` identifies a connector's input and output signals. Policies are configuration values; the component or transport implements their behavior.

## Implement a component

Choose the factory contract for the component's position:

| Factory               | Constructed role                               |
| --------------------- | ---------------------------------------------- |
| `ReceiverFactory<C>`  | Source with a typed downstream consumer        |
| `ProcessorFactory<C>` | Stage consuming and forwarding one signal      |
| `ExporterFactory<C>`  | Terminal consumer for one signal               |
| `ConnectorFactory<C>` | Bridge for a declared input/output signal pair |

A factory supplies its type, default configuration, and creation method; the factory interface it implements states the kind. Use an immutable record implementing `ComponentConfig`, or `ComponentConfig.NONE` when no configuration is needed. A factory can implement `SignalSupport` to restrict accepted signals; otherwise generic receiver, processor, and exporter factories are treated as signal-capable. Connectors declare `supportedPairs()`.

The core includes helpers for small components:

- `ProcessorFactory.map(type, signal, transform)` wraps a synchronous domain transform.
- `ProcessorFactory.filter(type, signal, predicate)` wraps a whole-batch predicate.
- `ExporterFactory.of(type, terminal)` wraps an asynchronous terminal callback.

The [first pipeline](getting-started.md#run-a-first-pipeline) demonstrates a terminal callback. Use a full component implementation when you need owned resources, scheduling, buffering, or custom lifecycle. To give your own exporter a queue, wrap it in a `QueuedExporter` in its factory; see [Exporter queues](delivery.md#exporter-queues).

A component receives its metrics handle and clock through the `CreateContext` its factory is given, so `start()` takes no arguments. A processor, an exporter, and a connector are each a `SignalConsumer` of the signal they accept; a connector emits into the consumer it was created with.

Implementations must return non-null completion stages and outcomes, release resources during shutdown, and report delayed losses when flushing buffered work. A buffering component records each loss after acknowledgement in a `LossLedger` and takes its contents into the report of a flush that completes, so a loss is reported exactly once even when a flush times out.

A custom receiver opens a `RequestContext` per request with the request's own cancellation signal, and closes it once the response is settled. Preserve request context until ownership transfers. Use the rules in [Delivery and lifecycle](delivery.md) rather than inventing another acknowledgement contract.

## Self-observability

`GatewayMetrics` defines a monotonic counter handle and a sampled gauge registration. An instrument is identified by its name and its attributes: the bundled components report under `otlp4j.component`, the component id, and an instrument that covers one signal also under `otlp4j.signal`, so two exporters report separate series of the same instrument. Implementations must be thread-safe because components report from concurrent processing and delivery threads. Close gauge registrations when their owners stop.

Install an implementation through `GatewayBuilder.build(new ComponentContext(metrics, clock))` or an owned transport builder's `.telemetry(metrics)`. Unconfigured runtimes use `GatewayMetrics.noop()`. The [`LoggingGatewayMetrics` sample](../otlp4j-samples/src/main/java/dev/nthings/otlp4j/samples/LoggingGatewayMetrics.java) illustrates an adapter.

The bundled components report these instruments:

| Instrument | Kind | Attributes | Reports |
| --- | --- | --- | --- |
| `otlp4j.exporter.export.success`, `.failure` | Counter | component | Batches the endpoint acknowledged, and batches rejected or failed in transit |
| `otlp4j.exporter.export.items`, `.bytes`, `.duration.nanos`, `.retries` | Counter | component | Items, request bytes, send latency, and retry attempts |
| `otlp4j.exporter.queue.bytes` | Gauge | component, signal | Encoded bytes acknowledged and not yet delivered or given up |
| `otlp4j.exporter.queue.refused.items` | Counter | component, signal | Items refused to the sender because the queue was full, stopping, or failing to write to disk, or could never hold them |
| `otlp4j.exporter.queue.lost.items` | Counter | component, signal | Items acknowledged and then lost |
| `otlp4j.receiver.admission.in_flight.requests`, `.bytes` | Gauge | component | Requests and bytes in flight |
| `otlp4j.receiver.admission.rejected` | Counter | component | Requests refused at admission |

A `QueuedExporter` reports to its `QueueObserver`, and the owner of the exporter logs and counts. The SPI is not an automatic bridge to a monitoring backend, and the SDK exporter bridge does not implement such a backend.

## Component and transport configuration

Use [Built-in components](components.md) for factory/configuration pairs and their supported signals. Use [Transport](transport.md) for `OtlpReceiverConfig`, `OtlpExporterConfig`, `Tls`, `ClientAuth`, `Compression`, and header configuration.

`Headers` validates outgoing header names and values. Environment parsing is reached through the exporter builder's `fromEnvironment()` method; its parser is an internal implementation detail.
