# Gateway metrics

These metrics report how much telemetry a gateway receives, exports, holds, and loses, and how long each step takes. To install them, see [Observe a gateway](observability.md#send-metrics-and-spans-to-opentelemetry).

## Instruments

The bundled components report these instruments. An item is a span, a metric data point, a log record, or a profile.

| Instrument | Kind | Unit | Attributes | Reports |
| --- | --- | --- | --- | --- |
| `otlp4j.receiver.request.items` | Counter | `{item}` | component, signal, outcome | Items in the requests the receiver decoded |
| `otlp4j.receiver.request.duration` | Histogram | `s` | component, signal, outcome | Time from a decoded request to its result |
| `otlp4j.receiver.request.malformed` | Counter | `{request}` | component, signal | Requests the receiver could not decode |
| `otlp4j.receiver.admission.rejected` | Counter | `{request}` | component | Requests refused at [admission](receiving.md#admission-and-size-limits) |
| `otlp4j.receiver.admission.in_flight.requests` | Gauge | `{request}` | component | Requests in flight |
| `otlp4j.receiver.admission.in_flight.bytes` | Gauge | `By` | component | Request bytes in flight, from the first that arrives |
| `otlp4j.processor.dropped.items` | Counter | `{item}` | component, signal | Items the [filter](components.md#filtering-and-routing) or a [sampler](sampling.md) discarded |
| `otlp4j.processor.refused.items` | Counter | `{item}` | component, signal | Items the [memory limiter](components.md#memory-limiting) or a full [tail sampler](sampling.md#delivery) refused |
| `otlp4j.sampler.traces` | Counter | `{trace}` | component, signal, rule, decision | Traces that a rule of a [tail sampler](sampling.md#rules) decided about |
| `otlp4j.sampler.held.bytes` | Gauge | `By` | component, signal | Estimated heap of the spans a tail sampler holds |
| `otlp4j.sampler.early.traces` | Counter | `{trace}` | component, signal | Traces decided before their time because the [memory](sampling.md#size-the-memory) was full |
| `otlp4j.sampler.late.items` | Counter | `{item}` | component, signal | Spans that arrived after the decision about their trace |
| `otlp4j.exporter.queue.bytes` | Gauge | `By` | component, signal | Bytes that count toward the [capacity](queues.md#capacity): acknowledged and not yet delivered or given up |
| `otlp4j.exporter.queue.wait.duration` | Histogram | `s` | component, signal | Time the oldest payload of a batch waited for its first delivery |
| `otlp4j.exporter.queue.refused.items` | Counter | `{item}` | component, signal | Items refused to the sender because the queue was full, stopping, or failing to write to disk, or could never hold them |
| `otlp4j.exporter.queue.lost.items` | Counter | `{item}` | component, signal | Items acknowledged and then [lost](queues.md#losses) |
| `otlp4j.exporter.export.items` | Counter | `{item}` | component, signal, outcome | Items in finished exports |
| `otlp4j.exporter.export.duration` | Histogram | `s` | component, signal, outcome | Time an export took, including its wire retries and the waits between them |
| `otlp4j.exporter.export.bytes` | Counter | `By` | component, signal | Encoded request bytes in finished exports, before compression |
| `otlp4j.exporter.export.retries` | Counter | `{retry}` | component, signal | Wire attempts beyond the first |

The attributes tell the series of one instrument apart:

| Attribute | Value |
| --- | --- |
| `otlp4j.component` | The component id, such as `otlp/in` |
| `otlp4j.signal` | `traces`, `metrics`, `logs`, or `profiles` |
| `otlp4j.outcome` | How the delivery ended, as listed below |
| `otlp4j.rule` | The name of the rule, or `remainder` for traces that met none |
| `otlp4j.decision` | `kept` or `dropped` |

| Outcome | Meaning |
| --- | --- |
| `accepted` | The next step took the items. For an exporter with a queue, the receiver's next step is that queue |
| `retryable` | The items were rejected, and the sender may send them again |
| `permanent` | The items were rejected, and sending them again cannot help |

A partial success is one accepted delivery. Its rejected items count as `permanent`, because OTLP does not allow the sender to retry them. An export that was cancelled counts as `retryable`.

## Compare numbers

The [symptom table](observability.md#investigate-a-problem) tells which metric to look at. Keep these limits in mind when you compare them:

- **A queue ends the wait of the sender.** With a queue, `receiver.request.duration` ends when the request is queued. Without one it includes the export.
- **Redelivery repeats items.** An item that the queue exports again counts in `export.items` each time. Leave out `retryable` to count only final results.
- **Received and exported items can differ.** The filter and the samplers drop items, which `processor.dropped.items` counts. Your own processors can drop items too, connectors derive new ones, and each exporter in a fan-out counts its own.
- **Unread requests have no items.** A request that is refused at admission, malformed, or too large is not in `receiver.request.items`.
- **Application inputs report nothing.** The code that submits a batch gets its result directly.

## In OpenTelemetry

The OpenTelemetry adapter keeps the name, unit, description, and attributes of each instrument, under the instrumentation scope `dev.nthings.otlp4j`. Durations are histograms with bucket boundaries from 0.5 ms to 60 s. To choose other boundaries, register a view with your meter provider.

Gateways that share a meter provider need distinct component ids. Otherwise their counters add up and only one of their gauges is reported.
