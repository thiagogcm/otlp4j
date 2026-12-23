# Exporter queues

An exporter queue separates the sender from the destination. It acknowledges telemetry once it holds it, merges it into larger requests, and redelivers a request that the destination failed. Use this guide to size the queue, to choose what happens when it is full, and to keep it on disk.

Every OTLP exporter in a graph has one queue per signal, and all of its signals share one wire client. A destination that is down or slow holds back only its own queues. To give an exporter of your own a queue, see [Extending otlp4j](extending.md#queue-your-own-exporter).

## Configure a queue

Four policies describe a queue. Set them on the [exporter config](exporting.md#configure-an-exporter) with `queue(...)` and `redelivery(...)`:

| Policy | Sets | Default |
| --- | --- | --- |
| `DeliveryQueuePolicy` | Capacity in bytes, consumer count, full-queue behavior, and the two policies below | 64 MiB capacity, 10 consumers, `FAIL` when full, batching on, in memory |
| `BatchPolicy` | Request size range in bytes, longest wait, and extra partition headers | Ready at 1 MiB or after 200 milliseconds, at most 4 MiB, no partitioning |
| `PersistencePolicy` | Directory that keeps the queue on disk, and whether to wait for the storage device | None. When set, `fsync` is off unless you turn it on |
| `RedeliveryPolicy` | Backoff and the total time to keep trying | 5 seconds initial delay, `1.5` multiplier, `0.5` jitter, 30 seconds cap, 5 minutes in total |

This exporter holds up to 256 MiB per signal and waits up to one second to build requests of at least 2 MiB:

```java
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.time.Duration;
import java.util.List;

var mib = 1024L * 1024;
var config = OtlpExporterConfig.builder()
        .endpoint("backend.example.com", 4317)
        .queue(new DeliveryQueuePolicy(256 * mib, 10, OverflowPolicy.FAIL,
                new BatchPolicy(2 * mib, 4 * mib, Duration.ofSeconds(1), List.of()), null))
        .redelivery(new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofSeconds(2), 1.5, 0.5, Duration.ofSeconds(20)),
                Duration.ofMinutes(10)))
        .build();
```

### Export without a queue

With `noQueue()` the graph exporter exports synchronously and nothing redelivers: the [sender sees](receiving.md#responses) every failure of the destination. An owned `OtlpExporter` from `OtlpExporter.builder()` has no queue: its caller gets the result of the bounded export and decides what to do with it.

## Capacity

The capacity is in bytes of encoded OTLP requests. The OTLP exporter encodes each payload before it enters the queue and keeps only those bytes, so the capacity is close to the memory the queue holds, or to the disk space of a [persistent queue](#persistence). It covers a payload from its acknowledgement until its delivery is settled, which includes requests being exported and requests waiting for redelivery.

Size it for the outage it must absorb: the encoded bytes per second you export, multiplied by the seconds to cover. A payload larger than the whole capacity is refused permanently.

Each queue has its own capacity, so an exporter that carries four signals can hold four times the configured value. An encoded payload that several exporters queue is stored once, but counts toward each of their capacities.

## Batching

A batch becomes ready at `minBytes` or once its first payload has waited `flushTimeout`. While every consumer is busy it keeps growing, up to `maxBytes`, so requests get larger when the destination is slower than the senders.

```mermaid
stateDiagram-v2
    [*] --> Filling: first payload
    Filling --> Ready: minBytes, flushTimeout, or flush
    Ready --> Exporting: a consumer is free
    Exporting --> [*]: settled
    note right of Ready: Accepts payloads up to maxBytes
```

| Goal | Setting |
| --- | --- |
| Export at once, and merge only under load | `minBytes` of `1` |
| Fewer, larger requests from many small senders | Higher `minBytes` and `flushTimeout` |
| Stay under the destination's request limit | `maxBytes` at or below that limit |
| One request per submission | `null` batch policy |

With the defaults, a gateway with little traffic exports a payload up to 200 milliseconds after acknowledging it. A flush or shutdown exports a batch that is still filling at once.

**Size limits.** A submission above `maxBytes` is split into several requests, admitted together or not at all. The exporter's `maxRequestBytes` applies when it is lower than `maxBytes`. A single span, data point, log record, or profile cannot be split. An item above `maxRequestBytes` that arrives alone is refused permanently, so its sender is told. One that arrives beside smaller items is lost at export and reported, and the others are delivered. Without batching nothing is split, so a submission above `maxRequestBytes` is refused permanently.

**Splitting cost.** Each part repeats its resource, scope, and shared profile dictionary entries. When those nearly fill `maxBytes`, the parts would dwarf the submission. A split that would weigh more than 64 times the submission is not made, and the submission is exported whole.

**Shared outcome.** A merged request succeeds, fails, and is redelivered as one. A destination that rejects it permanently because of one submission rejects the others in it too.

**Partitions.** `metadataKeys` lists the client headers that keep submissions apart. Only submissions with equal values for those headers share a request. An absent header, an empty value list, and different values are distinct partitions. This compares request metadata, not resource attributes. The partition headers reach a custom exporter through `ConsumeContext`. The OTLP exporter also partitions by the headers it [forwards](exporting.md#forward-client-headers), so list a header in `metadataKeys` only to separate requests without telling the destination why.

## Redelivery

| Outcome of an attempt | Redelivery |
| --- | --- |
| `Accepted` | Done |
| `Partial` | Done: redelivering would send the accepted items twice |
| `Rejected` with `PERMANENT` | Lost at once |
| `Rejected` with `RETRYABLE` | Wait for the larger of the jittered backoff and the retry-after hint, then try again |

The queue gives up a request as soon as the next wait would pass the budget, so a hint longer than the remaining budget gives up immediately. A budget of `ChronoUnit.FOREVER.getDuration()` never gives up: the queue then holds its data until the destination returns, and the overflow policy decides what happens to the telemetry that no longer fits. A redelivering request occupies its worker, which keeps concurrency within the consumer count. A flush waits for a redelivering request, up to the flush deadline.

## Overflow

A refusal belongs to the caller it is returned to, so it is not a loss.

| Overflow policy | A full queue | Accounting |
| --- | --- | --- |
| `FAIL` | Returns a retryable refusal with a retry-after hint; the sender sees `503` or `UNAVAILABLE` | Counted in `otlp4j.exporter.queue.refused.items`; not in the flush report |
| `DROP_NEWEST` | Discards the arriving payload and acknowledges it | A loss |
| `DROP_OLDEST` | Evicts the oldest waiting payloads until the arriving one fits, and acknowledges it. Discards the arriving payload when requests being exported leave no room for it | A loss |

A queue that has stopped accepting returns a retryable shutdown refusal and records nothing.

## Losses

Telemetry given up, evicted, discarded, or abandoned is lost after it was acknowledged. A failed request does not affect the requests behind it. The exporter logs the loss at WARN with the component id, item count, and reason, adds the items to `otlp4j.exporter.queue.lost.items`, and includes them in the flush report. For a failed request it does so before the flush returns.

## Persistence

A queue is in memory unless its policy has a `PersistencePolicy`, and a process that ends loses what the memory holds. On disk the queue survives a restart and can be larger than the heap.

This exporter holds up to 10 GiB per signal and keeps trying until the destination returns:

```java
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.nio.file.Path;
import java.time.temporal.ChronoUnit;

var gib = 1024L * 1024 * 1024;
var config = OtlpExporterConfig.builder()
        .endpoint("backend.example.com", 4317)
        .queue(new DeliveryQueuePolicy(10 * gib, 10, OverflowPolicy.FAIL, BatchPolicy.defaults(),
                PersistencePolicy.in(Path.of("/var/lib/my-gateway/queues"))))
        .redelivery(new RedeliveryPolicy(
                RedeliveryPolicy.defaults().backoff(), ChronoUnit.FOREVER.getDuration()))
        .build();
```

The disk replaces the memory queue; it is not an overflow area behind it. Batching, partitions, redelivery, and overflow work the same way.

```mermaid
sequenceDiagram
    participant Sender
    participant Queue as Exporter queue
    participant Disk
    participant Destination
    Sender->>Queue: consume(payload)
    Queue->>Disk: Write payload and its headers
    Queue-->>Sender: Accepted
    Queue->>Disk: Read a batch
    Queue->>Destination: Export merged request
    Destination-->>Queue: Accepted
    Queue->>Disk: Mark payloads finished
    Note over Queue,Disk: A restart delivers whatever is not marked
```

The heap holds about 100 bytes for each waiting submission, plus the requests being exported: at most about twice `maxBytes` for each consumer.

### What survives

| Event | What happens to acknowledged telemetry |
| --- | --- |
| The process crashes or is killed | The next start delivers it |
| The machine crashes or loses power | With `fsync`, the next start delivers it. Without, the most recent writes can be lost |
| Shutdown | It stays on disk for the next start. Call `flush` first to deliver it before stopping |
| The redelivery budget runs out, or the destination rejects it permanently | Lost, as with a queue in memory |
| The disk is full or fails to write | It is safe. New submissions are refused retryably, so their senders keep them |
| A stored payload is damaged | That payload is lost and reported; the others are delivered |

`PersistencePolicy.in(directory)` leaves `fsync` off, so an acknowledgement costs a write to the operating system's cache. With `fsync` it waits for the storage device, and concurrent senders share that wait. Leave it off unless losing the last moments before a machine failure is unacceptable.

### Before you enable it

**Redelivery budget.** The default budget of five minutes also applies to a queue on disk. To carry telemetry through a longer outage, raise the `RedeliveryPolicy` budget along with the capacity.

**Duplicates.** Delivery is at least once. A request that the destination accepted just before a crash, or whose answer had not arrived when the shutdown budget ended, is delivered again.

**Restart.** Recovered telemetry is queued in the order it arrived, ahead of new submissions. It counts against the capacity and has a new redelivery budget. If you lowered the request size limit, stored payloads above it are split, unless batching is off. It is found again only under the same directory, exporter id, and signal. A `Pipeline` numbers its exporters in the order you add them (`otlp/0`, `otlp/1`), so changing that order gives each queue another exporter's telemetry. Use a [gateway](gateways.md) to name exporters.

**One owner.** One running exporter can use a queue's directory. A second one, in the same process or another, fails to start. Give each replica of an application its own directory.

**Disk space.** Payloads are stored in files of a sixteenth of the capacity, between 1 MiB and 64 MiB. A file is deleted once everything in it is finished, so the files can take up somewhat more than the capacity.

**Privacy.** The files hold telemetry unencrypted, with the client headers the queue keeps: the partition headers and those the exporter [forwards](exporting.md#forward-client-headers). If you forward `authorization`, it is written to disk. On POSIX systems the queue creates its directories accessible to their owner only.

## Memory

The sum of the capacities of the queues in memory bounds the telemetry held for delivery. Add the working memory of the requests being received, encoded, merged, and compressed, and keep the total well below the maximum heap. A receiver's admission limits cover a payload only until it is acknowledged. A [memory limiter](components.md#memory-limiting) protects the heap when other work in the process competes for it.

## Shutdown

Shutdown ends redelivery. What happens to the telemetry in the queue depends on where it is:

- **In memory**, a running wait ends and its request gets one last attempt, and each queued request gets one attempt.
- **On disk**, the queue waits only for the exports already running and leaves the rest for the next start.

The exporter then shuts down its wire client with the remaining budget, even when the drain ran out of time. A request in memory that does not make it is a loss, and shutdown throws to report it. A destination that never answers cannot hold shutdown past its deadline.
