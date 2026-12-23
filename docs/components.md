# Built-in components

Add `otlp4j-components` for reusable processors and the span metrics connector. Register a factory with its default configuration or pass an explicit configuration record through a [pipeline](pipelines.md) or [gateway](gateways.md). Batching is part of the [exporter queue](delivery.md#batching), not a component.

| Component | Factory | Configuration | Signals |
| --- | --- | --- | --- |
| Memory limiting | `MemoryLimiterProcessorFactory` | `MemoryLimiterConfig` | All four |
| Filtering and routing | `FilterProcessorFactory` | `FilterConfig` | All four |
| Span metrics | `SpanMetricsConnectorFactory` | `SpanMetricsConnectorConfig` | Traces -> metrics |

## Memory limiting

The memory limiter samples the heap that survived the last garbage collection, so garbage waiting to be collected does not count as pressure. Below the hard threshold it forwards payloads; at the hard threshold it refuses ingress retryably with a retry-after hint. It resumes admission when a later sample falls below that threshold. The soft state provides an internal collection hook, but the built-in factory leaves it as a no-op and does not call `System.gc()`.

| Setting                                         | Default                 |
| ----------------------------------------------- | ----------------------- |
| Check interval                                  | 1 second                |
| Hard threshold (`limitBytes`)                   | 80% of the maximum heap |
| Spike band (`spikeLimitBytes`)                  | A quarter of the limit  |
| Soft threshold (`limitBytes - spikeLimitBytes`) | 60% of the maximum heap |
| Refusal retry-after hint                        | 1 second                |

The sample changes only when the JVM collects, which has two consequences:

- **Set the limit as a share of the heap.** The JVM may let a large heap fill well past a small fixed limit before it collects, so such a limit is noticed late and can stay exceeded long after the memory was released.
- **Refusal ends at a collection.** A busy application collects on its own. For one that goes idle under G1, set the JVM option `-XX:G1PeriodicGCInterval` to bound the wait.

Choose thresholds for the host application's heap, not just telemetry payload size. Put the limiter first in the pipeline, so that it refuses incoming work before an exporter queue accepts ownership. A sampled limiter is not a reservation system or a hard upper bound on process memory.

## Filtering and routing

The filter processor decides each resource group of a payload separately. It forwards the groups that match `include` and do not match `exclude`, each with all its items, and discards the rest.

| Configuration | Kept resource groups |
| --- | --- |
| `FilterConfig.defaults()` | All |
| `FilterConfig.keep(match)` | Those matching `match` |
| `new FilterConfig(include, exclude)` | Those matching `include` and not `exclude` |

Use `MatchSpec.all()` for an explicit catch-all and `MatchSpec.none()` for no match. A `MatchSpec` matches when any contained rule matches. Within a `MatchRule`, every configured condition must match. Regular expressions match the whole string.

```java
import dev.nthings.otlp4j.components.routing.FilterConfig;
import dev.nthings.otlp4j.components.routing.MatchRule;
import dev.nthings.otlp4j.components.routing.MatchSpec;

var checkout = MatchRule.builder()
        .resourceAttribute("service.name", "checkout")
        .header("x-tenant-id", "tenant-a")
        .build();
var branch = FilterConfig.keep(MatchSpec.of(checkout));
```

Conditions apply at two levels:

| Condition | Tested against | Outcome within one payload |
| --- | --- | --- |
| `resourceAttribute`, `resourceAttributeRegex` | Each resource group's string value for the key | Can differ between resource groups |
| `header`, `headerRegex` | The request's client headers, by case-insensitive name; one matching value is enough | Same for every resource group |
| `domainPredicate` | The whole domain batch | Same for every resource group |

A payload whose groups are all kept is forwarded as received, and a payload whose groups are all discarded is not forwarded. Neither case requests the domain batch unless a rule uses `domainPredicate(...)`. A payload with both kept and discarded groups is decoded and forwarded with only its kept groups, so that reduced batch is encoded again on export. A payload without resource groups cannot satisfy a resource condition; its header and domain conditions still decide it.

To route to several destinations, [build several pipelines](gateways.md#wire-named-components) that share a source and start each with its own filter. Each branch receives exactly the resource groups its condition selects, and overlapping conditions send a group to every matching branch. To select individual items instead of resource groups, add a `map` stage that uses the batch's [item filters](model.md#select-and-replace-items).

A payload the filter discards entirely returns `Accepted`. When some groups are kept, the result is the downstream consumer's result for the forwarded groups. A discard is a policy decision, not a queue-overflow loss, and is not added to a flush report's dropped-item count.

## Span metrics

The span metrics connector turns spans into the rate, errors, and duration (RED) of every operation of every service. [Wire it](gateways.md#derive-another-signal) as a sink of a trace pipeline and a source of a metrics pipeline.

| Question | Metric | How to read it |
| --- | --- | --- |
| How often is an operation called? | `traces.span.metrics.calls`, a monotonic sum in `{span}` | Its rate |
| How often does it fail? | The same metric | The rate of the series with `status.code` equal to `STATUS_CODE_ERROR` |
| How long does it take? | `traces.span.metrics.duration`, a histogram in seconds | Its percentiles |

The metric names, attribute names, and attribute values are those of the Collector's span metrics connector, so queries written for it work here too. One difference matters: durations are in seconds, while the Collector still defaults to milliseconds. For Jaeger's service performance monitoring, set `latency_unit` to `s`.

### Series

Every combination of these attributes is a series, with one point in each metric:

| Attribute | Value |
| --- | --- |
| `service.name` | The service, when the span's resource names it |
| `span.name` | The span name |
| `span.kind` | `SPAN_KIND_SERVER`, `SPAN_KIND_CLIENT`, and so on |
| `status.code` | `STATUS_CODE_UNSET`, `STATUS_CODE_OK`, or `STATUS_CODE_ERROR` |
| Each configured dimension | The span's value for that key, or else its resource's. Left out when neither has one |
| `otlp4j.instance.id` | A random id of the running connector. It keeps replicas of a gateway from writing to the same series; sum over it in queries |

The resource of the metrics carries only `service.namespace` and `service.name`, so all instances of a service are measured together. To tell more apart, name the attributes as dimensions. A gateway that receives several environments, for example, needs `deployment.environment.name`:

```java
import dev.nthings.otlp4j.components.connector.SpanMetricsConnectorConfig;
import dev.nthings.otlp4j.components.connector.SpanMetricsConnectorFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import java.time.Duration;

var spanMetrics = graph.connector(
        ComponentId.parse("span_metrics"),
        new SpanMetricsConnectorFactory(),
        SpanMetricsConnectorConfig.builder()
                .dimensions("deployment.environment.name", "http.route")
                .interval(Duration.ofSeconds(30))
                .build());
```

### Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `interval` | 60 seconds | How often the metrics are emitted |
| `temporality` | `CUMULATIVE` | Whether points count from the start of their series, as Prometheus expects, or only since the previous emission (`DELTA`) |
| `dimensions` | None | More attributes that tell series apart |
| `durationBounds` | 16 bounds from 0.5 ms to 60 s | The upper bounds of the histogram's buckets |
| `maxSeries` | 10,000 | The most series kept apart |
| `seriesExpiration` | 1 hour | How long a cumulative series is still emitted after its last span. It is kept longer when its last values could not be delivered |

The connector keeps its series in memory, and `maxSeries` bounds them. Once the limit is reached, spans that need a new series are counted together in one series whose only other attribute is `otel.metric.overflow`. If that series appears, look for span names or dimensions that contain identifiers, such as `GET /cart/4711`, and [rewrite them](pipelines.md) before the connector. Raise the limit only when the values are legitimate.

### Delivery

The connector acknowledges spans once it has aggregated them, so a failure to deliver the metrics never reaches the sender of the spans. It emits every interval, on a flush, and when the gateway shuts down.

| Event | Cumulative | Delta |
| --- | --- | --- |
| The metrics pipeline refuses an emission retryably | The next emission covers it | It is merged into the next emission |
| The metrics pipeline rejects an emission permanently | The next emission covers it | It is lost, and the next [flush report](delivery.md#flush-reports) or the shutdown reports it |
| The last emission fails | The shutdown fails | The shutdown fails |
| The process crashes | The spans since the last emission are not counted | The same |

Every failed emission is logged at WARN.

The connector reads every span. A request that the gateway would otherwise forward [without decoding it](architecture.md#payloads-and-wire-fidelity) is therefore decoded.

### What the numbers cover

- **Only the spans that arrive.** Place the connector before any stage that samples or filters spans, unless the metrics should leave those spans out. Spans that an SDK did not sample are missing from the counts.
- **Repeated requests count again.** A sender that retries a request sends its spans twice, and the connector does not detect that.
- **All clients together.** The metrics carry no [client headers](transport.md#forward-client-headers), so the destination cannot tell tenants from them. For metrics per tenant, [filter by header](#filtering-and-routing) into one connector for each tenant.
