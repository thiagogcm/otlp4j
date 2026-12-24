# Public API map

Use this page to find a public type and the guide that explains it. The reference of each method is in the Javadoc, which [verification](development.md#build-and-check) generates from the sources.

Public library modules use explicit JPMS exports. Reference types are non-null by default in packages marked `@NullMarked`; exceptions use explicit nullable annotations. Generated protocol classes are covered by the [internal module boundary](architecture.md#jpms-encapsulation).

## Entry points

| Need                                         | Main public types                                                                  | Guide                                                          |
| -------------------------------------------- | ---------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| One in-process signal flow                   | `Pipeline<T>`                                                                      | [Pipelines](pipelines.md)                                      |
| Receivers, connectors, and several pipelines | `Gateway`, `GatewayBuilder`, `PipelineBuilder<T>`                                  | [Gateways](gateways.md)                                        |
| Typed component references                   | `ReceiverHandle`, `InputHandle<T>`, `ExporterHandle`, `ConnectorHandle<I, O>`      | [Gateway wiring](gateways.md#wire-components)                  |
| Graph diagnostics                            | `GraphValidationException`, `Diagnostic`, `DiagnosticCode` in `service.validation` | [Gateway validation](gateways.md#validate-and-inspect-a-graph) |
| Sending OTLP                                 | `OtlpExporter`, `OtlpClient`, `Compression`                                        | [Exporting OTLP](exporting.md)                                 |
| Receiving OTLP                               | `OtlpReceiver`, `OtlpServer`, `ClientAuth`                                         | [Receiving OTLP](receiving.md)                                 |
| Protocol and TLS of either                   | `OtlpProtocol`, `Tls`                                                              | [Transport](transport.md)                                      |
| Queue in front of any exporter               | `OtlpQueue`, `QueuePolicy`                                                         | [Extending otlp4j](extending.md#queue-your-own-exporter)       |
| Built-in processors and connectors           | `MemoryLimiter`, `ResourceFilter`, `Match`, `ProbabilitySampler`, `TailSampler`, `TraceRule`, `TraceMatch`, `SpanMetrics` | [Built-in components](components.md)                           |
| SDK exporter adaptation                      | `SdkExporters`, `SdkProfileExporters`                                              | [SDK integration](sdk-integration.md)                          |
| Gateway metrics and spans in OpenTelemetry   | `OpenTelemetryGatewayMetrics`, `OpenTelemetryGatewayTracing`                       | [Observe a gateway](observability.md)                          |
| Telemetry values                             | `SignalData` and the other types in `dev.nthings.otlp4j.model`                     | [Domain model](model.md)                                       |

Pipelines, gateways, and handles are in `dev.nthings.otlp4j.service`. Transport types are in `.transport`, built-in components in the packages of `.components`, and OpenTelemetry adapters in `.opentelemetry`.

A module import, such as `import module dev.nthings.otlp4j.service;`, brings in every public type of a module. It also covers the core contracts and the model, which the module passes on to its users.

## Core contracts

All packages below have the prefix `dev.nthings.otlp4j.core`. To implement these contracts, see [Extending otlp4j](extending.md).

| Package      | Main types                                                                                        | Responsibility                                                        |
| ------------ | ------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `.signal`    | `Signal<T>`, `Payload<T>`, `PayloadCodec<T>`                                                      | Signal identity, batch views, and payload weight and storage          |
| `.consumer`  | `SignalConsumer<T>`, `SignalConsumers`, `Downstream<T>`, `TelemetryInput<T>`, `BatchHandler<T>`   | Delivery from one step to the next, and application input             |
| `.consumer`  | `ConsumeContext`, `ClientMetadata`, `Deadline`, `TraceContext`                                    | Request metadata, time budget, and the spans a payload comes from     |
| `.component` | `Component`, `Receiver`, `Processor<T>`, `Exporter<T>`, `Connector<I>`, `NetworkBound`            | Lifecycle and processing components                                   |
| `.component` | `ComponentFactory` and one factory for each kind, `ComponentContext`, `ComponentId`, `TimeBudget` | Settings, construction, and identity                                  |
| `.result`    | `DeliveryResult`, `Disposition`, `DeliveryReason`, `FlushReport`, `LossLedger`                    | Delivery and drain outcomes                                           |
| `.policy`    | `QueuePolicy`, `BatchPolicy`, `RedeliveryPolicy`, `PersistencePolicy`, `OverflowPolicy`           | Settings of an [exporter queue](queues.md#configure-a-queue)          |
| `.policy`    | `RetryPolicy`, `BackoffPolicy`                                                                    | Settings of [wire retries](exporting.md#retries-and-time-budgets)     |
| `.delivery`  | `QueuedExporter<T>`                                                                               | An exporter with a queue in front of it                               |
| `.pipeline`  | `PipelineId`                                                                                      | Signal and optional pipeline name                                     |
| `.telemetry` | `GatewayMetrics`, `GatewayTracing`                                                                | Where components report [metrics](metrics.md) and [spans](tracing.md) |
| `.telemetry` | `LogThrottle`                                                                                     | Keeps a warning that every request can repeat from flooding the log   |
