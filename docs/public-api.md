# Public API map

Use this page to find a public type and the guide that explains it. The reference of each method is in the Javadoc, which [verification](development.md#build-and-check) generates from the sources.

Public library modules use explicit JPMS exports. Reference types are non-null by default in packages marked `@NullMarked`; exceptions use explicit nullable annotations. Generated protocol classes are covered by the [internal module boundary](architecture.md#jpms-encapsulation).

## Entry points

| Need | Main public types | Guide |
| --- | --- | --- |
| One in-process signal flow | `Pipeline<T>`, `Pipeline.Builder<T>` | [Pipelines](pipelines.md) |
| Several component paths | `Gateway`, `GatewayBuilder`, `PipelineBuilder`, `GatewayRuntime` | [Gateways](gateways.md) |
| Typed component references | `ComponentHandle` and its kinds: `ReceiverHandle`, `InputHandle<T>`, `ProcessorHandle`, `ExporterHandle`, `ConnectorHandle` | [Gateway wiring](gateways.md#wire-named-components) |
| Lifecycle budgets | `ServiceOptions` | [Lifecycle and deadlines](delivery.md#lifecycle-and-deadlines) |
| Graph diagnostics | `GraphValidationException`, `Diagnostic`, `DiagnosticCode` in `service.validation` | [Gateway validation](gateways.md#validate-and-inspect-a-graph) |
| Receivers and exporters without a graph | `OtlpReceiver`, `OtlpExporter` | [Owned transports](transport.md#owned-transports) |
| Receivers in a graph | `OtlpReceiverFactory`, `OtlpReceiverConfig`, `ClientAuth` | [Receiving OTLP](receiving.md) |
| Exporters in a graph | `OtlpExporterFactory`, `OtlpExporterConfig`, `Compression` | [Exporting OTLP](exporting.md) |
| Protocol and TLS of either | `OtlpProtocol`, `Tls` | [Transport](transport.md) |
| Built-in processors and connectors | Factory and configuration pairs in `.components` | [Built-in components](components.md) |
| SDK exporter adaptation | `SdkExporters` | [SDK integration](sdk-integration.md) |
| Gateway metrics and spans in OpenTelemetry | `OpenTelemetryGatewayMetrics`, `OpenTelemetryGatewayTracing` | [Observe a gateway](observability.md) |
| Telemetry values | Types in `dev.nthings.otlp4j.model` | [Domain model](model.md) |

Service builders, handles, options, and runtimes are in `dev.nthings.otlp4j.service`. Transport types are in `.transport`; OpenTelemetry adapters are in `.opentelemetry`.

## Core contracts

All packages below have the prefix `dev.nthings.otlp4j.core`. To implement these contracts, see [Extending otlp4j](extending.md).

| Package | Main types | Responsibility |
| --- | --- | --- |
| `.signal` | `SignalDescriptor<T>`, `SignalPair<I, O>`, `Payload<T>`, `PayloadSizer`, `PayloadCodec<T>` | Signal identity, batch views, and payload weight and storage |
| `.consumer` | `SignalConsumer<T>`, `SignalConsumers`, `TelemetryInput<T>` | Delivery callbacks and application input |
| `.consumer` | `ConsumeContext`, `RequestContext`, `ClientMetadata`, `Deadline`, `TraceContext` | Request metadata, time budget, cancellation, and the spans a payload comes from |
| `.component` | `Component`, `Receiver`, `Processor<T>`, `Exporter<T>`, `Connector<I>` | Lifecycle and processing components |
| `.component` | Component factories, `ComponentConfig`, `ComponentId`, `ComponentKind` | Construction, configuration, identity |
| `.component` | `ComponentContext`, `CreateContext`, `TimeBudget`, `SignalSupport`, `NetworkBound` | Runtime context and capabilities |
| `.result` | `DeliveryResult`, `Disposition`, `DeliveryReason`, `Provenance`, `FlushReport`, `LossLedger` | Delivery and drain outcomes |
| `.policy` | `DeliveryQueuePolicy`, `BatchPolicy`, `PersistencePolicy`, `OverflowPolicy`, `RedeliveryPolicy` | Settings of an [exporter queue](queues.md#configure-a-queue) |
| `.policy` | `RetryPolicy`, `BackoffPolicy`, `TimeoutPolicy` | Settings of [wire retries](exporting.md#retries-and-time-budgets) |
| `.delivery` | `QueuedExporter<T>` | Decorator that gives an exporter a byte-bounded queue with batching, optional redelivery, and optional persistence. It logs and counts what it loses |
| `.pipeline` | `PipelineId` | Signal and optional pipeline name |
| `.telemetry` | `GatewayMetrics`, `GatewayTracing` | Where components report [metrics](metrics.md) and [spans](tracing.md) |
| `.telemetry` | `LogThrottle` | Keeps a warning that every request can repeat from flooding the log |

`SignalDescriptor` has four fixed descriptors, one for each signal and its batch type. A `SignalPair` names the input and output signals of a connector.
