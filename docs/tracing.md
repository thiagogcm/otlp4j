# Gateway tracing

A gateway can record a span for each request it receives and for each export that carries the telemetry on. Use this guide to send those spans to your tracing backend and to follow one request through the gateway. Tracing is off until you install a tracing implementation.

The spans describe the gateway's work. They are separate from the spans that your applications send through it, which the gateway never changes.

## Record spans with OpenTelemetry

Add `otlp4j-opentelemetry` and build the gateway with `OpenTelemetryGatewayTracing`. It takes any OpenTelemetry `TracerProvider`:

```java
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;

// builder is your GatewayBuilder, and openTelemetry your application's OpenTelemetry instance.
var gateway = builder.build(ComponentContext.defaults()
        .withMetrics(OpenTelemetryGatewayMetrics.create(openTelemetry.getMeterProvider()))
        .withTracing(OpenTelemetryGatewayTracing.create(openTelemetry.getTracerProvider())));
```

Metrics and tracing are independent, so you can install either one alone. A receiver or exporter that you own without a gateway takes the same object through its builder's `.tracing(tracing)`.

> **Keep the spans out of the gateway they describe.** Each export of a span would record another span, without end. Send them to a destination directly, or through a pipeline of their own that has no tracing.

The [Collector demo](../otlp4j-samples/src/main/java/dev/nthings/otlp4j/samples/CollectorDemo.java) uses such a pipeline. Close the gateway first, then the tracer provider, then the pipeline, for the same reasons as with [metrics](metrics.md#report-through-opentelemetry).

## How the spans connect

The gateway reads and writes [W3C trace context](https://www.w3.org/TR/trace-context/) in the `traceparent` and `tracestate` headers. A sender that traces its own exports therefore sees the gateway in its trace, and so does the destination.

| Span | Kind | Covers | Parent |
| --- | --- | --- | --- |
| `receive <signal>` | Server | An admitted request, from before it is decoded to its result | The span that the sender names in `traceparent`, if any |
| `export <signal>` | Client | One export with all its attempts | The span of the request, when it carries one |

A queue merges requests. An export that carries several requests has no single parent, so it starts a trace of its own and links to the span of each request:

```mermaid
flowchart LR
    subgraph A[Trace of sender A]
        SA[export in sender A] --> RA[receive traces]
    end
    subgraph B[Trace of sender B]
        SB[export in sender B] --> RB[receive traces]
    end
    subgraph C[Trace of the batch]
        E[export traces] --> D[receive in the destination]
    end
    E -.->|link| RA
    E -.->|link| RB
```

Some exports have neither a parent nor a link:

- telemetry that an application submits to an input of the gateway
- telemetry that a connector derives, such as [span metrics](components.md#span-metrics)
- telemetry that a [queue on disk](delivery.md#persistence) recovered after a restart, because the queue keeps trace context only in memory

When no queue is involved, such an export takes the current OpenTelemetry span of the calling thread as its parent. An `OtlpExporter` that you own therefore joins the trace of the code that calls it.

## Attributes

| Attribute | On | Meaning |
| --- | --- | --- |
| `otlp4j.component` | Both | Component id, such as `otlp/in` |
| `otlp4j.signal` | Both | `traces`, `metrics`, `logs`, or `profiles` |
| `otlp4j.items` | Both | Spans, data points, log records, or profiles in the request |
| `otlp4j.bytes` | Both | Size of the request before compression |
| `otlp4j.outcome` | Both | `accepted`, `retryable`, or `permanent`, as in the [metrics](metrics.md#instruments) |
| `otlp4j.rejected.items` | Both | Items that a partial success rejected |
| `otlp4j.reason` | Rejections | Where the failure happened, such as `downstream`, `timeout`, or `local_failure` |

A rejection sets the span status to error, with the message that the sender gets, and records its cause. A `retry` event on an export has the failure of the attempt before it in `otlp4j.failure`. A redelivery from the queue is a new export, with a span of its own.

A request that the receiver refuses before it reads the body has no span, so that an overloaded gateway does no extra work. The [metrics](metrics.md#instruments) count those requests.

## Choose how much to record

The sampler of your tracer provider decides which spans are recorded. The default sampler follows the decision of the sender for requests, and records every batch that starts its own trace. To record fewer batches, set the root sampler:

```java
import io.opentelemetry.sdk.trace.samplers.Sampler;

SdkTracerProvider.builder().setSampler(Sampler.parentBased(Sampler.traceIdRatioBased(0.01)));
```

OpenTelemetry keeps at most 128 links per span by default. To see every request of a larger batch, raise the limit with `setMaxNumberOfLinks` in the provider's `SpanLimits`.

Do not list `traceparent` in [`forwardHeaders`](transport.md#forward-client-headers). The export replaces it with its own, and the queue could no longer merge requests from different traces.

## Write another adapter

To record spans with something other than OpenTelemetry, implement `GatewayTracing`. It starts a span for each request and each export, and returns the headers that identify the span to the next one. Calls come from many threads at once. They run on the threads that serve requests, so an implementation must not block or throw.
