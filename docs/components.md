# Built-in components

Add `otlp4j-components` for reusable processors and the span metrics connector. Each is an immutable value that you hand to a [pipeline](pipelines.md) or [gateway](gateways.md). Its `with` methods return a changed copy. Batching is part of the [exporter queue](queues.md#batching), not a component.

| Component               | Create it with                                              | Add it with      | Signals           |
| ----------------------- | ----------------------------------------------------------- | ---------------- | ----------------- |
| Memory limiting         | `MemoryLimiter.defaults()`                                  | `via(...)`       | All four          |
| Filtering and routing   | `ResourceFilter.keep(match)` or `drop(match)`               | `via(...)`       | All four          |
| [Sampling](sampling.md) | `ProbabilitySampler.keep(ratio)` or `TailSampler.of(rules)` | `via(...)`       | Traces            |
| Span metrics            | `SpanMetrics.defaults()`                                    | `connector(...)` | Traces to metrics |

## Memory limiting

The memory limiter measures the heap that survived the last garbage collection, so garbage waiting to be collected does not count as pressure. Below its limit it forwards payloads. From the limit on it refuses them retryably, with a hint of how long to wait, and it resumes once a later measurement is below the limit.

| Setting             | Default                 | Meaning                                           |
| ------------------- | ----------------------- | ------------------------------------------------- |
| `withCheckInterval` | 1 second                | How often the heap is measured                    |
| `withLimitBytes`    | 80% of the maximum heap | The retained heap from which payloads are refused |
| `withRetryAfter`    | 1 second                | The wait asked of a refused client                |

The measurement changes only when the JVM collects, which has two consequences:

- **Set the limit as a share of the heap.** The JVM may let a large heap fill well past a small fixed limit before it collects, so such a limit is noticed late and can stay exceeded long after the memory was released.
- **Refusal ends at a collection.** A busy application collects on its own. For one that goes idle under G1, set the JVM option `-XX:G1PeriodicGCInterval` to bound the wait.

Choose the limit for the host application's heap, not just telemetry payload size. Put the limiter first in the pipeline, as in `gateway.traces().from(receiver).via(MemoryLimiter.defaults())`, so that it refuses incoming work before a queue takes responsibility for it. The limiter is not a reservation system or a hard upper bound on process memory.

## Filtering and routing

A `ResourceFilter` decides each resource group of a payload separately, and forwards the groups it keeps with all their items. `keep(match)` forwards what the condition holds for, and `drop(match)` forwards the rest.

A `Match` is one condition. Combine conditions with `and`, `or`, and `negate`:

```java
import dev.nthings.otlp4j.components.routing.Match;
import dev.nthings.otlp4j.components.routing.ResourceFilter;

var checkoutOfTenantA = Match.resourceAttribute("service.name", "checkout")
        .and(Match.header("x-tenant-id", "tenant-a"));
gateway.traces().from(receiver).via(ResourceFilter.keep(checkoutOfTenantA)).to(backend);
```

Conditions apply at two levels:

| Condition                                     | Tested against                                                               | Within one payload                 |
| --------------------------------------------- | ---------------------------------------------------------------------------- | ---------------------------------- |
| `resourceAttribute`, `resourceAttributeRegex` | The string value of the attribute in each resource group                     | Can differ between resource groups |
| `header`, `headerRegex`                       | The headers of the client, by name in any case. One matching value is enough | Same for every resource group      |
| `batch`                                       | The whole batch, with a predicate of yours                                   | Same for every resource group      |

Regular expressions match the whole string.

**Cost.** Only a `batch` condition decodes a payload, and only when the conditions before it leave the matter open. Put it last. A payload whose groups are all kept is forwarded as received. A payload with both kept and dropped groups is decoded, and encoded again on export.

**Routing.** To route to several destinations, build several pipelines from one source and start each with a filter of its own. A group goes to every pipeline whose condition it meets:

```java
gateway.traces("eu").from(receiver)
        .via(ResourceFilter.keep(Match.resourceAttribute("region", "eu"))).to(frankfurt);
gateway.traces("us").from(receiver)
        .via(ResourceFilter.keep(Match.resourceAttribute("region", "us"))).to(oregon);
```

To select single items instead of resource groups, use a `map` stage with the [item filters](model.md#select-and-replace-items) of the batch.

**Results.** The sender of a payload that is dropped entirely gets `Accepted`. Otherwise it gets the answer for the groups that were kept. Dropping is a policy and not a loss, so flush reports do not count it.

## Span metrics

The span metrics connector turns spans into the rate, errors, and duration (RED) of every operation of every service. [Wire it](gateways.md#derive-another-signal) as a sink of a trace pipeline and a source of a metrics pipeline.

| Question                          | Metric                                                   | How to read it                                                         |
| --------------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------- |
| How often is an operation called? | `traces.span.metrics.calls`, a monotonic sum in `{span}` | Its rate                                                               |
| How often does it fail?           | The same metric                                          | The rate of the series with `status.code` equal to `STATUS_CODE_ERROR` |
| How long does it take?            | `traces.span.metrics.duration`, a histogram in seconds   | Its percentiles                                                        |

The metric names, attribute names, and attribute values are those of the Collector's span metrics connector, so queries written for it work here too. One difference matters: durations are in seconds, while the Collector still defaults to milliseconds. For Jaeger's service performance monitoring, set `latency_unit` to `s`.

### Series

Every combination of these attributes is a series, with one point in each metric:

| Attribute                 | Value                                                                                                                        |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `service.name`            | The service, when the span's resource names it                                                                               |
| `span.name`               | The span name                                                                                                                |
| `span.kind`               | `SPAN_KIND_SERVER`, `SPAN_KIND_CLIENT`, and so on                                                                            |
| `status.code`             | `STATUS_CODE_UNSET`, `STATUS_CODE_OK`, or `STATUS_CODE_ERROR`                                                                |
| Each configured dimension | The span's value for that key, or else its resource's. Left out when neither has one                                         |
| `otlp4j.instance.id`      | A random id of the running connector. It keeps replicas of a gateway from writing to the same series; sum over it in queries |

The resource of the metrics carries only `service.namespace` and `service.name`, so all instances of a service are measured together. To tell more apart, name the attributes as dimensions. A gateway that receives several environments, for example, needs `deployment.environment.name`:

```java
import dev.nthings.otlp4j.components.connector.SpanMetrics;
import java.time.Duration;

var spanMetrics = gateway.connector(SpanMetrics.defaults()
        .withDimensions("deployment.environment.name", "http.route")
        .withInterval(Duration.ofSeconds(30)));
```

### Settings

| Setting                | Default                       | Meaning                                                                                                                          |
| ---------------------- | ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `withInterval`         | 60 seconds                    | How often the metrics are emitted                                                                                                |
| `withTemporality`      | `CUMULATIVE`                  | Whether points count from the start of their series, as Prometheus expects, or only since the previous emission (`DELTA`)        |
| `withDimensions`       | None                          | More attributes that tell series apart                                                                                           |
| `withDurationBounds`   | 16 bounds from 0.5 ms to 60 s | The upper bounds of the histogram's buckets                                                                                      |
| `withMaxSeries`        | 10,000                        | The most series kept apart                                                                                                       |
| `withSeriesExpiration` | 1 hour                        | How long a cumulative series is still emitted after its last span. It is kept longer when its last values could not be delivered |

The connector keeps its series in memory, and `withMaxSeries` bounds them. Once the limit is reached, spans that need a new series are counted together in one series whose only other attribute is `otel.metric.overflow`. If that series appears, look for span names or dimensions that contain identifiers, such as `GET /cart/4711`, and [rewrite them](pipelines.md) before the connector. Raise the limit only when the values are legitimate.

### Delivery

The connector acknowledges spans once it has aggregated them, so a failure to deliver the metrics never reaches the sender of the spans. It emits every interval, on a flush, and when the gateway shuts down.

| Event                                                | Cumulative                                        | Delta                                                                                         |
| ---------------------------------------------------- | ------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| The metrics pipeline refuses an emission retryably   | The next emission covers it                       | It is merged into the next emission                                                           |
| The metrics pipeline rejects an emission permanently | The next emission covers it                       | It is lost, and the next [flush report](delivery.md#flush-reports) or the shutdown reports it |
| The last emission fails                              | The shutdown fails                                | The shutdown fails                                                                            |
| The process crashes                                  | The spans since the last emission are not counted | The same                                                                                      |

Every failed emission is logged at WARN.

The connector reads every span. A request that the gateway would otherwise forward [without decoding it](architecture.md#payloads-and-wire-fidelity) is therefore decoded.

### What the numbers cover

- **Only the spans that arrive.** Place the connector [before any stage that samples](sampling.md#measure-before-you-sample) or filters spans, unless the metrics should leave those spans out. Spans that an SDK did not sample are missing from the counts.
- **Repeated requests count again.** A sender that retries a request sends its spans twice, and the connector does not detect that.
- **All clients together.** The metrics carry no [client headers](exporting.md#forward-client-headers), so the destination cannot tell tenants from them. For metrics per tenant, [filter by header](#filtering-and-routing) into one connector for each tenant.
