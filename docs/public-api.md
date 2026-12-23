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
| Gateway metrics and spans in OpenTelemetry | `OpenTelemetryGatewayMetrics`, `OpenTelemetryGatewayTracing` | [Gateway metrics](metrics.md), [Gateway tracing](tracing.md) |
| Telemetry values | Types in `dev.nthings.otlp4j.model` | [Domain model](model.md) |

Service builders, handles, options, and runtimes are in `dev.nthings.otlp4j.service`. Transport types are in `.transport`; OpenTelemetry adapters are in `.opentelemetry`.

## Core contracts

All packages below have the prefix `dev.nthings.otlp4j.core`.

| Package | Main types | Responsibility |
| --- | --- | --- |
| `.signal` | `SignalDescriptor<T>`, `SignalPair<I, O>`, `Payload<T>`, `PayloadSizer`, `PayloadCodec<T>` | Signal identity, batch views, and payload weight and storage |
| `.consumer` | `SignalConsumer<T>`, `SignalConsumers`, `TelemetryInput<T>` | Delivery callbacks and application input |
| `.consumer` | `ConsumeContext`, `RequestContext`, `ClientMetadata`, `Deadline`, `TraceContext` | Request metadata, time budget, cancellation, and the spans a payload comes from |
| `.component` | `Component`, `Receiver`, `Processor<T>`, `Exporter<T>`, `Connector<I>` | Lifecycle and processing components |
| `.component` | Component factories, `ComponentConfig`, `ComponentId`, `ComponentKind` | Construction, configuration, identity |
| `.component` | `ComponentContext`, `CreateContext`, `TimeBudget`, `SignalSupport`, `NetworkBound` | Runtime context and capabilities |
| `.result` | `DeliveryResult`, `Disposition`, `DeliveryReason`, `Provenance`, `FlushReport`, `LossLedger` | Delivery and drain outcomes |
| `.policy` | `BatchPolicy`, `DeliveryQueuePolicy`, `PersistencePolicy`, `OverflowPolicy`, `RetryPolicy`, `RedeliveryPolicy`, `BackoffPolicy`, `TimeoutPolicy` | Immutable policy values |
| `.delivery` | `QueuedExporter<T>` | Decorator that gives an exporter a byte-bounded queue with batching, optional redelivery, and optional persistence. It logs and counts what it loses |
| `.pipeline` | `PipelineId` | Signal and optional pipeline name |
| `.telemetry` | `GatewayMetrics` | Counters, duration histograms, and gauges for component health; see [Gateway metrics](metrics.md) |
| `.telemetry` | `GatewayTracing` | Spans for requests and exports; see [Gateway tracing](tracing.md) |
| `.telemetry` | `LogThrottle` | Keeps a warning that every request can repeat from flooding the log |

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

`start()`, `flush(budget)`, and `shutdown(budget)` may block, because the gateway calls them on virtual threads. Their defaults do nothing, so a component without resources or buffered telemetry implements none of them, and an exporter can be a lambda. A `TimeBudget` counts from the moment the operation began, so pass it on rather than computing deadlines.

A component receives its metrics handle and clock through the `CreateContext` its factory is given. A processor, an exporter, and a connector are each a `SignalConsumer` of the signal they accept; a connector emits into the consumer it was created with.

Implementations must return a non-null stage and outcome for each payload, release resources during shutdown, and report delayed losses when flushing buffered work. A buffering component records each loss after acknowledgement in a `LossLedger` and takes its contents into the report of a flush that completes, so a loss is reported exactly once even when a flush times out.

A custom receiver opens a `RequestContext` per request with the request's own cancellation signal, and closes it once the response is settled. Preserve request context until ownership transfers. Use the rules in [Delivery and lifecycle](delivery.md) rather than inventing another acknowledgement contract.

## Component and transport configuration

Use [Built-in components](components.md) for factory/configuration pairs and their supported signals. Use [Transport](transport.md) for `OtlpReceiverConfig`, `OtlpExporterConfig`, `Tls`, `ClientAuth`, `Compression`, and header configuration.
