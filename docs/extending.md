# Extending otlp4j

You can add your own receivers, processors, exporters, and connectors to a pipeline or gateway, and report the gateway's metrics and spans to a system of your choice. Use this guide to choose the contract to implement and to follow its rules.

## Choose how much to implement

A function is enough for a component that holds no resources and no telemetry:

| Helper | Component |
| --- | --- |
| `ProcessorFactory.map(type, signal, transform)` | Replaces each batch with the transform's result |
| `ProcessorFactory.filter(type, signal, predicate)` | Keeps or discards each batch |
| `ExporterFactory.of(type, terminal)` | Hands each payload to an asynchronous callback |

The [first pipeline](getting-started.md#run-a-first-pipeline) uses an exporter made of a callback. Implement a factory when the component has settings, resources, a buffer, or a schedule of its own:

| Factory | Creates |
| --- | --- |
| `ReceiverFactory<C>` | A source that feeds pipelines of one or more signals |
| `ProcessorFactory<C>` | A stage that consumes one signal and passes it on |
| `ExporterFactory<C>` | The end of a pipeline of one signal |
| `ConnectorFactory<C>` | The end of a pipeline of one signal that feeds pipelines of another |

## Implement a component

A factory names its component type, its default configuration, and creates the component. The configuration is an immutable record that implements `ComponentConfig`, or `ComponentConfig.NONE` when there is nothing to configure.

This factory creates an exporter that appends each batch to a file. A queue in front of it batches, retries, and reports losses:

```java
import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.transport.OtlpPayloadSizer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class FileExporterFactory implements ExporterFactory<FileExporterFactory.Config> {

    public record Config(Path directory) implements ComponentConfig {}

    @Override
    public String type() {
        return "file";
    }

    @Override
    public Config defaultConfig() {
        return new Config(Path.of("."));
    }

    @Override
    public <T> Exporter<T> create(CreateContext ctx, Config config, SignalDescriptor<T> signal) {
        var provenance = new Provenance(ctx.id(), ComponentKind.EXPORTER, signal);
        var file = config.directory().resolve(signal.signalName() + ".txt");
        Exporter<T> append = (context, payload) -> {
            try {
                Files.writeString(file, payload.data() + System.lineSeparator(),
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                return DeliveryResult.accepted(provenance);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        };
        return new QueuedExporter<>(append, DeliveryQueuePolicy.defaults(), RedeliveryPolicy.defaults(),
                OtlpPayloadSizer.exact(), null, provenance, ctx.base().metrics());
    }
}
```

The exception counts as a [retryable failure](delivery.md#submission-results), so the queue delivers the batch again.

**Signals.** A factory serves every signal unless it implements `SignalSupport`. A connector factory declares its `supportedPairs()`. A gateway that needs a signal the factory does not support does not build.

**Results.** Return a result for each payload, never null. Return a permanent rejection only when sending the payload again cannot help, because it tells the sender to drop the data.

**Lifecycle.** `start()`, `flush(budget)`, and `shutdown(budget)` do nothing by default. They may block, because the gateway calls them on virtual threads and never two at once on one component. A `TimeBudget` counts from the start of the operation, so pass it on to every step instead of computing deadlines. Release every resource in `shutdown`, also when `start` failed or never ran.

**Losses.** A component that acknowledges telemetry before it delivers it must report what it loses afterwards. Record each loss in a `LossLedger`, and return the contents of the ledger from a flush that completes. Each loss is then reported exactly once, even when a flush times out. `QueuedExporter` does this for you.

**Context.** Pass the `ConsumeContext` on until you take ownership of the payload. `consume` runs on a virtual thread and blocks until it has a result. When the client goes away or the time limit passes, the receiver interrupts that thread: let the `InterruptedException` through. See [Request context and ownership](delivery.md#request-context-and-ownership).

**Interruption.** An interruption closes the `FileChannel` that the thread is using, also for the other requests that share it, and the socket of a blocking connection, which a database pool then has to replace. A stream from `Files.newOutputStream` stays open. Wrap a consumer in `SignalConsumer.uninterrupted(...)` to let it finish each payload on a thread of its own while the caller leaves at once. An exporter behind a `QueuedExporter` does not need this, because clients that go away do not reach the threads of the queue.

**Fan-out.** A payload that goes to several components reaches those that wait for a destination on threads of their own. A consumer that only stores the payload, as a queue does, returns true from `answersAtOnce()` and runs on the caller's thread, which costs less. `QueuedExporter` does this for you.

**Shared resources.** An exporter that carries several signals is created once per signal. To share one connection between them, keep it in `ctx.sharedComponents()`.

**Metrics and logs.** Report through `ctx.base().metrics()`, and read the time from `ctx.base().clock()`. Name the component id in each log message. A `LogThrottle` keeps a warning that every request can repeat from filling the log.

## Queue your own exporter

`QueuedExporter` gives any exporter the [queue](queues.md) that the OTLP exporter has. The example above keeps the queue in memory. Two helpers of `otlp4j-transport` adapt it to OTLP payloads:

| Helper | Purpose |
| --- | --- |
| `OtlpPayloadSizer.exact()` | Weighs a payload by the size of its OTLP request, so that the capacity and batch sizes are in OTLP bytes. A payload that arrived over OTLP is weighed at no cost. Any other one is encoded to weigh it |
| `OtlpPayloadCodec.of(signal)` | Stores a payload as its OTLP request, including fields this version does not model. Pass it in place of `null` to keep the queue [on disk](queues.md#persistence) |

Implement `PayloadSizer` and `PayloadCodec` yourself to use other units or another format.

## Report to another monitoring system

`GatewayMetrics` and `GatewayTracing` connect the gateway to a monitoring system. The [OpenTelemetry adapters](observability.md#send-metrics-and-spans-to-opentelemetry) implement them, and you can write your own. Install it with `ComponentContext.withMetrics(...)` or `withTracing(...)`.

Both are called from the threads that serve requests, many at the same time. An implementation must therefore be thread-safe, and must not block or throw.

| Interface | Implement | Rules |
| --- | --- | --- |
| `GatewayMetrics` | Counters, duration histograms, and gauges, created for the components that ask for them | The name and the attributes identify an instrument together. Sample a gauge until the registration that `gauge` returned is closed |
| `GatewayTracing` | A span for each request and each export | Return the headers that identify the span from `context()`, so that the next span can refer to it. A span ends once, through `end` or `fail` |

The [`LoggingGatewayMetrics` sample](../otlp4j-samples/src/main/java/dev/nthings/otlp4j/samples/LoggingGatewayMetrics.java) is a complete metrics adapter.
