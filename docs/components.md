# Built-in components

Add `otlp4j-components` for reusable processors and the span-count connector. Register a factory with its default configuration or pass an explicit configuration record through a [pipeline](pipelines.md) or [gateway](gateways.md).

| Component | Factory | Configuration | Signals |
| --- | --- | --- | --- |
| Batching | `BatchProcessorFactory` | `BatchProcessorConfig` | All four |
| Memory limiting | `MemoryLimiterProcessorFactory` | `MemoryLimiterConfig` | All four |
| Filtering and routing | `FilterProcessorFactory` | `FilterConfig` | All four |
| Span counting | `SpanCountConnectorFactory` | `SpanCountConnectorConfig` | Traces -> metrics |

## Batching

The batch processor coalesces accepted submissions, splits output to configured item and byte caps, and hands it to its delivery workers. Buffering transfers ownership, so inspect [flush reports](delivery.md#flush-reports) for failures after acceptance.

The processor acknowledges on accept and attempts each batch once; retries belong to the [exporter queue](delivery.md#exporter-queues-and-redelivery) behind it. Every loss after acceptance is logged at WARN with the component id, item count, and reason, counted in `otlp4j.batch.lost.items` of the configured [`GatewayMetrics`](public-api.md#self-observability), and recorded in the flush report. See [Batch delivery](delivery.md#batch-delivery).

`BatchPolicy.sendBatchSize` is a flush trigger, not a hard output-size cap. Set `sendBatchMaxSize` or `sendBatchMaxBytes` to enforce output limits. A zero hard cap disables that dimension. A zero timeout disables timed flushing; size triggers and explicit flush still apply.

`metadataKeys` partitions batches by the selected client-header values from `ConsumeContext`. Unset keys, empty value lists, and different header lists form distinct partitions. This partitions submissions by request metadata; it does not split items by resource attributes.

A batch is delivered with the partition headers only, because they are what its submissions share. The other headers and the client's principal stop at the processor, so with the default empty `metadataKeys` a batch carries no headers. A [header condition](#filtering-and-routing) behind the processor sees only the listed keys: list the header in `metadataKeys`, or place the filter before the processor.

### How submissions are weighed

Every byte figure comes from the configured `sizer`. A submission the sizer weighs counts toward `maxPendingBytes`. A submission it weighs as zero counts its items toward `maxPendingItems` instead.

| Sizer | Weighs | Cost |
| --- | --- | --- |
| `PayloadSizer.reported()`, the default | Payloads that carry an encoded size: those received over OTLP, including one whose batch a later stage replaced | None for a payload as received; one encode for a replaced one |
| `OtlpPayloadSizer.exact()` from `otlp4j-transport` | Every payload, at the exact size of its OTLP export request including resource and scope grouping | One discarded encode for each payload without a wire form |

Payloads without a wire form include batches submitted in process, SDK bridge exports, connector output, and the batches this processor builds. Under the default sizer they are bounded by `maxPendingSubmissions` and `maxPendingItems`, and weighing them costs nothing.

A hard byte cap (`sendBatchMaxBytes`) has to weigh the batches the processor builds, so the configuration rejects it unless a sizer other than the default is set. With the exact sizer the cap measures the complete serialized request. If one indivisible item exceeds an output byte cap, the processor refuses the submission permanently rather than emitting an oversized item. It also refuses a submission whose split would weigh more than 64 times its size: every request repeats its resource, its scope, and any profile dictionary entries its items share, so when those nearly fill the cap each request holds few items and the requests together would dwarf the submission. Byte limits do not measure JVM heap usage.

A submission can split into any number of requests. The admission limits below bound accepted work, and a flush is never refused after its submissions were acknowledged.

### Batching defaults

| Setting | Default | Meaning |
| --- | --- | --- |
| `batch.sendBatchSize` | 8192 items | Flush trigger |
| `batch.timeout` | 1 second | Timed flush for a partial batch |
| `batch.sendBatchMaxSize` | `0` | No hard item cap |
| `batch.sendBatchMaxBytes` | `0` | No hard output-byte cap |
| `batch.metadataKeys` | Empty | One metadata partition, delivered without headers |
| `numConsumers` | 1 | Delivery worker count |
| `maxPendingSubmissions` | 1024 | Accepted submissions retained across buffering, queueing, and delivery |
| `maxPendingBytes` | 64 MiB | Weight, as measured by the sizer, of accepted submissions still retained |
| `maxPartitions` | 1024 | Active metadata buffers awaiting flush |
| `maxPendingItems` | 262,144 items | Items still retained from submissions the sizer weighs as zero |
| `sizer` | `PayloadSizer.reported()` | Weigh only payloads that carry an encoded size |

`maxPendingSubmissions`, `maxPendingBytes`, and `maxPendingItems` cover accepted work across buffering, queueing, and delivery. The default item limit is what the default byte limit holds at 256 bytes per item. It is a starting point and it bounds a count, not memory: when item sizes vary widely, as with large log bodies, configure the exact sizer so the byte limit applies. A submission the sizer cannot weigh is admitted even when it exceeds `maxPendingItems`, provided no other unweighed work is pending; otherwise it is refused retryably, and under continuous unweighed traffic that can keep happening. A weighed submission above `maxPendingBytes` is always refused. `maxPartitions` counts only active batch buffers; a partition stops counting when its buffer moves to the delivery queue. Configure both admission and output limits: the admission limits bound all retained work, and the output limits shape each request. A submission receives `Accepted` before its batch is delivered, so the [flush report](delivery.md#flush-reports) and the loss counter carry a downstream failure, not the submission result.

### Configure a batch processor

For an existing typed `builder`, this configuration uses a smaller trigger and caps each output request. The byte cap needs the exact sizer, so the example also depends on `otlp4j-transport`:

```java
import dev.nthings.otlp4j.components.batch.BatchProcessorConfig;
import dev.nthings.otlp4j.components.batch.BatchProcessorFactory;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.transport.OtlpPayloadSizer;
import java.time.Duration;
import java.util.List;

var config = new BatchProcessorConfig(
        new BatchPolicy(512, 1024, 4L * 1024 * 1024,
                Duration.ofMillis(200), List.of("x-tenant-id")),
        1,
        256,
        16L * 1024 * 1024,
        64,
        32_768,
        OtlpPayloadSizer.exact());
builder.via(new BatchProcessorFactory(), config);
```

The last two arguments are `maxPendingItems` and the sizer. Without a byte cap, the five-argument constructor keeps their defaults.

### Batch profiles

The processor counts a profile as one item however many samples it holds, which is the unit of OTLP's `rejected_profiles`. One profile can outweigh thousands of spans, and the item settings assume about 256 bytes per item, so on their own they neither shape batches nor bound memory for this signal:

- `sendBatchSize` rarely fires, so a partial batch normally waits for the timeout, and only a byte cap limits the size of the merged request.
- Under the default sizer, profiles built in process or exported by the SDK bridge never count toward `maxPendingBytes`. Only `maxPendingSubmissions` and `maxPendingItems` limit them, which can retain far more memory than `maxPendingBytes` suggests. Profiles received over OTLP carry their size and are weighed.

Configure every batching profile pipeline with `OtlpPayloadSizer.exact()` and a `sendBatchMaxBytes` below the destination's request limit. Without a cap, encoding a merged batch can pass the exporter's `maxRequestBytes`, and the exporter then refuses that whole batch after its senders were told `Accepted`. Merged batches then split into requests within the cap, each with a [dictionary](model.md#profiles) holding only what it references, and pending profiles count at their encoded size. Weighing a payload without a wire form costs one encode, including its dictionary. A batch above the cap costs more, because the processor encodes each part it builds to weigh it. It splits a batch it flushes while holding the lock that admits new submissions, so a cap near the size of a typical submission keeps that work short.

A profile does not split: dividing one would repeat its id and change the `rejected_profiles` count of a partial success. A submission whose encoded form exceeds `sendBatchMaxBytes` and holds a profile that cannot fit is refused permanently, smaller profiles beside it included, so keep the cap above the largest profile your sources produce. A profile can also weigh more alone than inside its submission, because a dictionary numbers entries by first use, so a merged batch can fail to split although each submission fits the cap. The submissions then go out as separate requests instead of being merged, and a failure among them stays with that submission and appears in the [flush report](delivery.md#flush-reports).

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

Choose thresholds for the host application's heap, not just telemetry payload size. Put the limiter before buffering when you want it to refuse incoming work before the batch processor accepts ownership. A sampled limiter is not a reservation system or a hard upper bound on process memory.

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
| `header`, `headerRegex` | The request's client headers, or the [partition headers](#batching) behind a batch processor; one matching value is enough | Same for every resource group |
| `domainPredicate` | The whole domain batch | Same for every resource group |

A payload whose groups are all kept is forwarded as received, and a payload whose groups are all discarded is not forwarded. Neither case requests the domain batch unless a rule uses `domainPredicate(...)`. A payload with both kept and discarded groups is decoded and forwarded with only its kept groups, so that reduced batch is encoded again on export. A payload without resource groups cannot satisfy a resource condition; its header and domain conditions still decide it.

To route to several destinations, [build several pipelines](gateways.md#wire-named-components) that share a source and start each with its own filter. Each branch receives exactly the resource groups its condition selects, and overlapping conditions send a group to every matching branch. To select individual items instead of resource groups, add a `map` stage that uses the batch's [item filters](model.md#select-and-replace-items).

A payload the filter discards entirely returns `Accepted`. When some groups are kept, the result is the downstream consumer's result for the forwarded groups. A discard is a policy decision, not a queue-overflow loss, and is not added to a flush report's dropped-item count.

## Span counting

The connector emits one monotonic delta-sum metric per incoming trace batch. The value is the payload's span count, the unit is `{item}`, and the default name is `otlp4j.connector.span.count`. `SpanCountConnectorConfig` changes the name and description.

The metric uses an empty resource and the connector's instrumentation scope. It does not preserve per-service or per-span dimensions, compute latency histograms, or provide deduplication. Place filtering before the connector when the metric should count only retained spans.

Its delivery result comes from the destination metrics pipeline, so rejection there surfaces back to the trace path. See [connector wiring](gateways.md#derive-another-signal).
