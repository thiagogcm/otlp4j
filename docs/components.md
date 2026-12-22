# Built-in components

Add `otlp4j-components` for reusable processors and the span-count connector. Register a factory with its default configuration or pass an explicit configuration record through a [pipeline](pipelines.md) or [gateway](gateways.md). Batching is part of the [exporter queue](delivery.md#batching), not a component.

| Component | Factory | Configuration | Signals |
| --- | --- | --- | --- |
| Memory limiting | `MemoryLimiterProcessorFactory` | `MemoryLimiterConfig` | All four |
| Filtering and routing | `FilterProcessorFactory` | `FilterConfig` | All four |
| Span counting | `SpanCountConnectorFactory` | `SpanCountConnectorConfig` | Traces -> metrics |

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

## Span counting

The connector emits one monotonic delta-sum metric per incoming trace batch. The value is the payload's span count, the unit is `{item}`, and the default name is `otlp4j.connector.span.count`. `SpanCountConnectorConfig` changes the name and description.

The metric uses an empty resource and the connector's instrumentation scope. It does not preserve per-service or per-span dimensions, compute latency histograms, or provide deduplication. Place filtering before the connector when the metric should count only retained spans.

Its delivery result comes from the destination metrics pipeline, so rejection there surfaces back to the trace path. See [connector wiring](gateways.md#derive-another-signal).
