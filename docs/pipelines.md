# Typed pipelines

Use `Pipeline<T>` when your application submits one telemetry signal directly. The method that starts it fixes the batch type: `Pipeline.traces()` accepts `TracesData`, and `Pipeline.metrics()` accepts `MetricsData`.

For dependencies and a complete first program, start with [Getting started](getting-started.md). For network ingress or connected signals, use [Gateway graphs](gateways.md).

## Assemble a pipeline

This example removes a user identifier and exports a trace `batch` to an OTLP/gRPC destination on localhost. The destination must be running and accept traces.

```java
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.transport.OtlpExporter;

try (var traces = Pipeline.traces()
        .filter(data -> !data.isEmpty())
        .map(data -> data.mapSpans(span ->
                span.mapAttributes(attributes -> attributes.without("enduser.id"))))
        .to(OtlpExporter.grpc("http://localhost:4317"))
        .start()) {
    System.out.println(traces.submit(batch));
}
```

The stages run in the order you write them. Each batch then goes to every exporter:

| Method               | Effect                                                           |
| -------------------- | ---------------------------------------------------------------- |
| `filter(predicate)`  | Lets a whole batch through, or drops it                          |
| `map(transform)`     | Replaces a batch with the result of the transform                |
| `via(factory)`       | Adds a processor, such as a [built-in one](components.md)        |
| `to(factory)`        | Adds an exporter. Repeat it to send to several destinations      |
| `to(type, function)` | Ends in a function of yours. `type` names it in metrics and logs |

A pipeline needs at least one exporter. A second exporter or processor of the same type needs a name, as in `to("backup", OtlpExporter.grpc(url))`. The [gateway guide](gateways.md#names-and-ids) explains names.

See [Exporting OTLP](exporting.md) for TLS, headers, and retries. Handle the result as described in [Delivery and lifecycle](delivery.md#submission-results).

## Transform immutable batches

A `map` stage returns a replacement batch. The batch types' [item and resource operations](model.md#select-and-replace-items) keep the grouping by resource and scope, the schema URLs, and the items that a transform does not change.

For example, this pipeline adds a resource attribute to every resource group and keeps only server spans:

```java
import dev.nthings.otlp4j.model.Span;

Pipeline.traces()
        .map(data -> data.mapResources(resource ->
                resource.withAttribute("deployment.environment", "production")))
        .map(data -> data.filterSpans(span -> span.kind() == Span.Kind.SERVER))
        .filter(data -> !data.isEmpty())
        .to(OtlpExporter.grpc());
```

`filter` works on whole batches, so select items in a `map` stage. A batch left without items is still forwarded, which is why the example ends in a `filter`. The [end-to-end sample](../otlp4j-samples/src/main/java/dev/nthings/otlp4j/samples/OtlpE2eDemo.java) combines enrichment, redaction, and selection.

Transforms run on the thread that submits, so slow work in them holds up that thread.

## Check buffered delivery

`submit` returns what the exporters answered. An `OtlpExporter` answers once its [queue](queues.md) holds the batch, and exports it later. Read both outcomes: the result of `submit` tells whether the queue took the batch, and the flush report tells whether anything was lost afterwards.

```java
import java.time.Duration;

// traces is the running pipeline of the first example.
System.out.println(traces.submit(batch));
var report = traces.flush(Duration.ofSeconds(5));
if (!report.isSuccess()) {
    throw new IllegalStateException("Telemetry was lost: " + report);
}
```

With [`withoutQueue()`](queues.md#export-without-a-queue) on the exporter, `submit` waits for the destination and returns its answer.

## Control the lifecycle

`start()` on the builder creates and starts a pipeline in one step. Call `build()` instead to get one that has not started, and start it later. A builder can create several pipelines, each with components of its own.

| Method              | Use it to                                                                 |
| ------------------- | ------------------------------------------------------------------------- |
| `flush(timeout)`    | Wait until the queues are empty, and learn what was lost                  |
| `shutdown(timeout)` | Deliver what the queues hold and stop, within a time you choose           |
| `close()`           | Do the same within the builder's `shutdownTimeout`, 30 seconds by default |

A pipeline that has stopped cannot start again. See [Lifecycle and deadlines](delivery.md#lifecycle-and-deadlines) for what happens when a component fails to start or takes too long to stop.

To see metrics and spans of the pipeline itself, set `reportMetrics` and `reportSpans` on the builder, as [Observe a gateway](observability.md#send-metrics-and-spans-to-opentelemetry) shows.
