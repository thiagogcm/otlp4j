# Extending otlp4j

You can add your own receivers, processors, exporters, and connectors to a pipeline or gateway, and report the gateway's metrics and spans to a system of your choice. Use this guide to choose the contract to implement and to follow its rules.

## Choose how much to implement

A function is enough for a component that holds no resources and no telemetry:

| Method                                                                                     | Your function                                                                                                |
| ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ |
| `map(transform)` and `filter(predicate)` on a [pipeline](pipelines.md#assemble-a-pipeline) | Changes or drops batches                                                                                     |
| `to(type, function)` on a pipeline                                                         | Takes each batch. It accepts the batch by returning, and rejects it by throwing                              |
| `ExporterFactory.of(type, function)`                                                       | The same, as an exporter that pipelines of several signals can share                                         |
| `ExporterFactory.ofConsumer(type, function)`                                               | Also gets the client's headers and the deadline, and decides on the [result](delivery.md#submission-results) |

Implement a factory when the component has settings, resources, a buffer, or a schedule of its own:

| Factory                  | Creates                                                                     |
| ------------------------ | --------------------------------------------------------------------------- |
| `ReceiverFactory`        | A source that feeds pipelines of one or more signals                        |
| `ProcessorFactory<T>`    | A stage of one pipeline, which hands on what it lets through                |
| `ExporterFactory`        | The end of the pipelines of one signal                                      |
| `ConnectorFactory<I, O>` | The end of the pipelines of signal `I`, which feeds pipelines of signal `O` |

## Implement a component

A factory names its component type and creates the component. Make it a record with one component for each setting. This factory creates an exporter that appends each batch to a file:

```java
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public record FileExporter(Path directory) implements ExporterFactory {

    @Override
    public String type() {
        return "file";
    }

    @Override
    public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
        var file = directory.resolve(signal.name() + ".txt");
        return (context, payload) -> {
            Files.writeString(file, payload.data() + System.lineSeparator(),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return DeliveryResult.accepted();
        };
    }
}
```

Use it like a bundled one, for example behind a [queue](#queue-your-own-exporter):

```java
gateway.logs().from(receiver).to(OtlpQueue.inFrontOf(new FileExporter(Path.of("/var/telemetry"))));
```

An exporter that has resources to open and close is a class that implements `Exporter<T>` and overrides the lifecycle methods.

**Consume.** `consume` does its work on the calling thread and returns the result. It may block, and it may throw any exception, which counts as a [retryable failure](delivery.md#submission-results). Return a permanent rejection only when sending the payload again cannot help, because it tells the sender to drop the data.

**Next step.** A processor or connector gets a `Downstream` to hand telemetry on to. It always answers with a result, whatever happens behind it. Return that result unless your component took responsibility for the payload.

**Signals.** How a factory says which signals it works on depends on its kind:

- **Processors.** The type parameter decides. A `ProcessorFactory<TracesData>` fits only pipelines of traces, and any other use does not compile. A `ProcessorFactory<SignalData>` fits every pipeline. Its processors must hand on batches of the type they get.
- **Connectors.** The type parameters decide, and `from()` and `to()` name the same signals.
- **Receivers and exporters.** They serve every signal unless the factory overrides `supports(signal)`. A gateway that needs a signal the factory does not support does not build.

**Lifecycle.** `start()`, `flush(budget)`, and `shutdown(budget)` do nothing by default. They may block, because the gateway calls them on virtual threads and never two at once on one component. A `TimeBudget` counts from the start of the operation, so pass it on to every step instead of computing deadlines. Release every resource in `shutdown`, also when `start` failed or never ran.

**Losses.** A component that acknowledges telemetry before it delivers it must report what it loses afterwards. Record each loss in a `LossLedger`, and return the contents of the ledger from a flush that completes. Each loss is then reported exactly once, even when a flush times out. `QueuedExporter` does this for you.

**Context.** Pass the `ConsumeContext` on until you take responsibility for the payload. When the client goes away or the time limit passes, the receiver interrupts the thread that runs `consume`: let the `InterruptedException` through. See [Request context and ownership](delivery.md#request-context-and-ownership).

**Interruption.** An interruption closes the `FileChannel` that the thread is using, also for the other requests that share it, and the socket of a blocking connection, which a database pool then has to replace. A stream from `Files.newOutputStream` stays open. To let an exporter finish each payload on a thread of its own while the caller leaves at once, register `factory.uninterrupted()` instead of the factory. A flush and a shutdown wait for those payloads. `SignalConsumer.uninterrupted(...)` does the same for a single consumer, but nothing waits for a payload whose caller has left. An exporter behind a `QueuedExporter` does not need this, because senders that give up do not reach the threads of the queue.

**Fan-out.** A payload that goes to several components reaches those that wait for a destination on threads of their own. A consumer that only stores the payload, as a queue does, returns true from `answersAtOnce()` and runs on the caller's thread, which costs less. `QueuedExporter` does this for you.

**Shared resources.** An exporter that carries several signals is created once per signal, each time with the same context. `ctx.shared(Connection::new)` creates one connection for all of them, on the first call.

**Metrics and logs.** Report through `ctx.metrics()` and `ctx.tracing()`, and read the time from `ctx.clock()`. Name the component, `ctx.id()`, in each log message. A `LogThrottle` keeps a warning that every request can repeat from filling the log.

## Queue your own exporter

`OtlpQueue.inFrontOf(factory)` gives any exporter the [queue](queues.md) that the OTLP exporter has: it batches, redelivers, and reports losses. Pass a [`QueuePolicy`](queues.md#configure-a-queue) as the second argument to size the queue or keep it on disk. It is in `otlp4j-transport`, because it weighs and stores payloads as OTLP requests.

To weigh or store payloads in another format, create a `QueuedExporter` in your factory with a `PayloadCodec` of your own. It needs no transport module. `OtlpPayloadCodec.of(signal)` is the codec that `OtlpQueue` uses.

The queue encodes each payload when it accepts it and holds only the encoding, so your exporter is given what `PayloadCodec.decode` returns. In memory, the queue holds that payload until it is delivered and counts only the encoded bytes. Let the payload keep the bytes and build its batch each time `data()` is called; one that keeps the batch takes several times the capacity you configured.

## Report to another monitoring system

`GatewayMetrics` and `GatewayTracing` connect the gateway to a monitoring system. The [OpenTelemetry adapters](observability.md#send-metrics-and-spans-to-opentelemetry) implement them, and you can write your own. Install it with `reportMetrics(...)` or `reportSpans(...)` on the builder of a gateway or pipeline.

Both are called from the threads that serve requests, many at the same time. An implementation must therefore be thread-safe, and must not block or throw.

| Interface        | Implement                                                                               | Rules                                                                                                                                        |
| ---------------- | --------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `GatewayMetrics` | Counters, duration histograms, and gauges, created for the components that ask for them | The name and the attributes identify an instrument together. Sample a gauge until the registration that `gauge` returned is closed           |
| `GatewayTracing` | A span for each request and each export                                                 | Return the headers that identify the span from `context()`, so that the next span can refer to it. A span ends once, through `end` or `fail` |

The [`LoggingGatewayMetrics` sample](../otlp4j-samples/src/main/java/dev/nthings/otlp4j/samples/LoggingGatewayMetrics.java) is a complete metrics adapter.
