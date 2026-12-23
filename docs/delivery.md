# Delivery and lifecycle

Treat submission, buffered ownership, downstream delivery, and shutdown as separate events. The result of a call describes the boundary that completed it. It is a durable-storage guarantee only where a [persistent queue](#persistence) is that boundary.

## Submission results

Consumers return `CompletionStage<DeliveryResult>`. Results include `Provenance`, which identifies the component, kind, and signal responsible for the outcome.

| Result | Meaning | Caller action |
| --- | --- | --- |
| `Accepted` | The processing boundary handled the payload or accepted ownership | Continue; flush if a buffer owns subsequent delivery |
| `Partial` | A terminal response reports some rejected items, or a warning about a request that was fully accepted | Record the rejection; do not retry the whole payload |
| `Rejected` with `RETRYABLE` | The whole payload was refused and retry may succeed | Apply the retry policy and any wait hint |
| `Rejected` with `PERMANENT` | The whole payload was refused without a retry recommendation | Report or discard according to application policy |

`Rejected` also carries a reason, message, optional cause, optional retry-after hint, and a downstream marker. Intentional filtering returns `Accepted` even though no data is forwarded.

`submit` completes at the first boundary that takes ownership. An [exporter queue](#exporter-queues) takes ownership on admission, and flush reports the later delivery result. The bundled OTLP exporter queues by default. The [span metrics connector](components.md#delivery) takes ownership too, because it aggregates spans before it delivers their metrics. On a path without a queue, `submit` completes with the direct downstream outcome. A successful admission is not a promise that every backend has stored the data.

```mermaid
sequenceDiagram
    participant App as Application
    participant Input as Application input
    participant Queue as Exporter queue
    participant Destination
    App->>Input: submit(batch)
    Input->>Queue: consume(payload)
    Queue-->>Input: Accepted ownership
    Input-->>App: Accepted
    Queue->>Destination: Export merged request
    Destination-->>Queue: Downstream result
    App->>Input: flush(timeout)
    Input->>Queue: Drain accepted work
    Queue-->>Input: FlushReport
    Input-->>App: FlushReport
```

A submission may throw or complete exceptionally for lifecycle misuse, cancellation, or a fatal failure, so handle exceptional completion alongside delivery results. Graph boundaries normalize every other component failure into a rejection:

| Failure                   | Rejection                                |
| ------------------------- | ---------------------------------------- |
| Undecodable payload       | Permanent, reason `PROTOCOL_TRANSLATION` |
| `TimeoutException`        | Retryable, reason `TIMEOUT`              |
| Any other exception       | Retryable, reason `LOCAL_FAILURE`        |
| Null result or null stage | Permanent: the component has a defect    |

A fatal `Error` stays exceptional. An unclassified failure is retryable, as in the OpenTelemetry Collector, because a permanent rejection tells the upstream sender to drop the data. A component that knows retrying cannot help returns a permanent rejection itself.

## Request context and ownership

`ConsumeContext` carries client headers, a deadline, and cancellation. Receivers capture request-scoped context so processors can route and enforce admission rules.

Before accepting a submission, an exporter queue checks cancellation and the incoming deadline. After acceptance it detaches delivery from the original request's cancellation and deadline, and export uses its own configured budget. Cancelling the original request does not reclaim work whose ownership has transferred. A batching queue delivers a request with only the client headers it is [partitioned by](#batching); without batching it keeps the submission's client metadata, which the OTLP exporter reduces to the headers it forwards.

## Flush reports

`flush(timeout)` waits for accepted work and returns a bounded summary of losses after buffered acceptance:

| Field | Counts or records |
| --- | --- |
| `rejectedItems` | Rejected items observed during draining |
| `droppedItems` | Items lost through queue overflow policies |
| `failedBatches` | Whole batches that failed downstream |
| `firstFailure` | The first available failure cause |
| `isSuccess()` | True only when all counters are zero and no failure is recorded |

A completed flush may return an unsuccessful report without throwing. Flush does not repeat direct submission outcomes, which include a refusal a queue returned to the submitter: the sender owns that retry, and a payload it delivers on the retry is not a loss. The counters overlap, because a whole-batch failure counts its rejected items, so do not add them as disjoint categories.

A flush visits the components from the inputs toward the exporters. An application input waits for the deliveries in progress when it is reached, and each downstream buffer takes its snapshot when reached. Submissions concurrent with those snapshots may be included. Flush is not a graph-wide transaction boundary that excludes all later submissions.

For a quiescent drain, stop the producer, wait for its submission calls, and then flush. Exact exclusion during concurrent submission would require barriers propagated through every buffering component.

A flush that runs out of time throws and takes no losses with it. What its components still report afterwards goes into the next flush, or into the failure of the shutdown when no flush completed in between.

## Exporter queues

Every OTLP exporter in a graph has one queue per signal, following the OTLP specification's per-destination queuing, acknowledgement, and retry. A payload is acknowledged once queued. Workers merge what waits in the queue into larger requests and export them. A destination that is down or slow holds back only its own queues.

| Policy | Default |
| --- | --- |
| `DeliveryQueuePolicy` | 64 MiB capacity, 10 consumers, `FAIL` when full, batching on, in memory |
| `PersistencePolicy` | None. When set, `fsync` is off unless you turn it on |
| `BatchPolicy` | Ready at 1 MiB or after 200 milliseconds, at most 4 MiB, no partitioning |
| `RedeliveryPolicy` | 5 seconds initial delay, `1.5` multiplier, `0.5` jitter, 30 seconds cap, 5 minutes in total |

Set them on the [exporter config](transport.md#queue-and-redelivery), where `noQueue()` makes the exporter synchronous.

### Capacity

The capacity is in bytes of encoded OTLP requests. The OTLP exporter encodes each payload before it enters the queue and keeps only those bytes, so the capacity is close to the memory the queue holds, or to the disk space of a [persistent queue](#persistence). It covers a payload from its acknowledgement until its delivery is settled, which includes requests being exported and requests waiting for redelivery.

Size it for the outage it must absorb: the encoded bytes per second you export, multiplied by the seconds to cover. A payload larger than the whole capacity is refused permanently.

Each queue has its own capacity, so an exporter that carries four signals can hold four times the configured value. An encoded payload that several exporters queue is stored once, but counts toward each of their capacities.

### Batching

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

**Partitions.** `metadataKeys` lists the client headers that keep submissions apart. Only submissions with equal values for those headers share a request. An absent header, an empty value list, and different values are distinct partitions. This compares request metadata, not resource attributes. The partition headers reach a custom exporter through `ConsumeContext`. The OTLP exporter also partitions by the headers it [forwards](transport.md#forward-client-headers), so list a header in `metadataKeys` only to separate requests without telling the destination why.

### Redelivery

| Outcome of an attempt | Redelivery |
| --- | --- |
| `Accepted` | Done |
| `Partial` | Done: redelivering would send the accepted items twice |
| `Rejected` with `PERMANENT` | Lost at once |
| `Rejected` with `RETRYABLE` | Wait for the larger of the jittered backoff and the retry-after hint, then try again |

The queue gives up a request as soon as the next wait would pass the budget, so a hint longer than the remaining budget gives up immediately. A budget of `ChronoUnit.FOREVER.getDuration()` never gives up: the queue then holds its data until the destination returns, and the overflow policy decides what happens to the telemetry that no longer fits. A redelivering request occupies its worker, which keeps concurrency within the consumer count. A flush waits for a redelivering request, up to the flush deadline.

### Overflow

A refusal belongs to the caller it is returned to, so it is not a loss.

| Overflow policy | A full queue | Accounting |
| --- | --- | --- |
| `FAIL` | Returns a retryable refusal with a retry-after hint; the sender sees `503` or `UNAVAILABLE` | Counted in `otlp4j.exporter.queue.refused.items`; not in the flush report |
| `DROP_NEWEST` | Discards the arriving payload and acknowledges it | A loss |
| `DROP_OLDEST` | Evicts the oldest waiting payloads until the arriving one fits, and acknowledges it. Discards the arriving payload when requests being exported leave no room for it | A loss |

A queue that has stopped accepting returns a retryable shutdown refusal and records nothing.

### Losses

Telemetry given up, evicted, discarded, or abandoned is lost after it was acknowledged. A failed request does not affect the requests behind it. The exporter logs the loss at WARN with the component id, item count, and reason, adds the items to `otlp4j.exporter.queue.lost.items`, and includes them in the flush report. For a failed request it does so before the flush returns.

### Persistence

By default the queues are in memory, and process termination loses what they hold. A `PersistencePolicy` in the `DeliveryQueuePolicy` keeps them on disk instead. See [Transport](transport.md#keep-the-queue-on-disk) for the configuration.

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

The disk replaces the memory queue; it is not an overflow area behind it. Batching, partitions, redelivery, and overflow work the same way, and the capacity can exceed the heap. The heap holds about 100 bytes for each waiting submission, plus the requests being exported: at most about twice `maxBytes` for each consumer.

| Event | What happens to acknowledged telemetry |
| --- | --- |
| The process crashes or is killed | The next start delivers it |
| The machine crashes or loses power | With `fsync`, the next start delivers it. Without, the most recent writes can be lost |
| Shutdown | It stays on disk for the next start. Call `flush` first to deliver it before stopping |
| The redelivery budget runs out, or the destination rejects it permanently | Lost, as with a queue in memory |
| The disk is full or fails to write | It is safe. New submissions are refused retryably, so their senders keep them |
| A stored payload is damaged | That payload is lost and reported; the others are delivered |

**Redelivery budget.** The default budget of five minutes also applies to a queue on disk. To carry telemetry through a longer outage, raise the `RedeliveryPolicy` budget along with the capacity.

**Duplicates.** Delivery is at least once. A request that the destination accepted just before a crash, or whose answer had not arrived when the shutdown budget ended, is delivered again.

**Restart.** Recovered telemetry is queued in the order it arrived, ahead of new submissions. It counts against the capacity and has a new redelivery budget. If you lowered the request size limit, stored payloads above it are split, unless batching is off. It is found again only under the same directory, exporter id, and signal. A `Pipeline` numbers its exporters in the order you add them (`otlp/0`, `otlp/1`), so changing that order gives each queue another exporter's telemetry. Use a [gateway](gateways.md) to name exporters.

**One owner.** One running exporter can use a queue's directory. A second one, in the same process or another, fails to start. Give each replica of an application its own directory.

**Disk space.** Payloads are stored in files of a sixteenth of the capacity, between 1 MiB and 64 MiB. A file is deleted once everything in it is finished, so the files can take up somewhat more than the capacity.

**Privacy.** The files hold telemetry unencrypted, with the client headers the queue keeps: the partition headers and those the exporter [forwards](transport.md#forward-client-headers). If you forward `authorization`, it is written to disk. On POSIX systems the queue creates its directories accessible to their owner only. The authenticated principal is not stored, so a custom exporter does not see it after a restart.

### Memory

The sum of the capacities of the queues in memory bounds the telemetry held for delivery. Add the working memory of the requests being received, encoded, merged, and compressed, and keep the total well below the maximum heap. A receiver's admission limits cover a payload only until it is acknowledged. A [memory limiter](components.md#memory-limiting) protects the heap when other work in the process competes for it.

### Shutdown

This describes a queue in memory; a [persistent queue](#persistence) waits only for the exports already running and leaves the rest on disk.

Shutdown ends redelivery: a running wait ends and its request gets one last attempt, and each queued request gets one attempt. The exporter then shuts down its wire client with the remaining budget, even when the drain ran out of time. A request that does not make it is a loss, and shutdown completes exceptionally to report it. A destination that never answers cannot hold shutdown past its deadline.

## Fan-out results

Fan-out invokes all peers and waits for their stages. Peers share an immutable payload, so replacing a batch in one branch does not change a sibling's view.

| Peer outcomes | Combined result |
| --- | --- |
| All accepted | `Accepted` |
| Partial outcomes with no whole-payload rejection | `Partial`, using the maximum rejected-item count across peers |
| Any retryable rejection, no permanent rejection | Retryable `Rejected`, using the largest available retry-after hint |
| Any permanent rejection | Permanent `Rejected` |

The maximum partial count avoids summing repeated reports about the same payload, but does not identify the union of rejected items across destinations. The merged result cannot express an atomic multi-destination commit.

One peer may accept while another refuses. Retrying the whole path can duplicate data at successful peers, and neither fan-out nor the [span metrics connector](components.md#what-the-numbers-cover) provides deduplication. [Exporter queues](#exporter-queues) contain this: each peer acknowledges and redelivers on its own, so an unavailable destination causes no sender retry. A full queue under `FAIL` does cause one, because its refusal reaches the sender through the merged result.

## Receiver responses

These are the bundled receiver's mappings. HTTP admission refusal refers to refusal by the receiver itself; a component's retryable rejection follows the whole-payload rejection mapping.

| Outcome | HTTP | gRPC |
| --- | --- | --- |
| Accepted | `200`, OTLP response | `OK`, OTLP response |
| Partial | `200`, OTLP partial-success response | `OK`, OTLP partial-success response |
| Retryable whole-payload rejection | `503` | `UNAVAILABLE` |
| Malformed request, or content a component cannot decode | `400` | `INVALID_ARGUMENT` |
| Other permanent whole-payload rejection | `500` | `INTERNAL` |
| Dispatcher failure no component classified | `503` | `UNAVAILABLE` |
| Receiver at capacity | `429` | `UNAVAILABLE` |
| Request exceeds decoded-message cap | `413` | `RESOURCE_EXHAUSTED` |
| Request outlasts its [time limit](transport.md#receiver-time-limits) | `503` | `DEADLINE_EXCEEDED` |

What an upstream sender sees of a downstream failure depends on the exporter:

| Exporter | Downstream failure | Sender sees |
| --- | --- | --- |
| Queued (default) | Any; the queue redelivers and reports losses | `200` / `OK` once queued |
| Queued (default) | Queue full or stopping | `503` / `UNAVAILABLE` |
| `noQueue()` | Retryable status, refused connection, or expired deadline | `503` / `UNAVAILABLE` with the wait hint |
| `noQueue()` | Permanent rejection | `500` / `INTERNAL` |

The exact downstream status is not forwarded. When available, rejection wait hints become HTTP `Retry-After` or gRPC retry trailers. Wire retry decisions and hint precedence are specified in [Transport](transport.md#retries-and-time-budgets).

## Lifecycle and deadlines

`Pipeline` and `GatewayRuntime` own component lifecycle. Their default `ServiceOptions` give the whole graph 30 seconds to start and 30 seconds to shut down. `start()`, `flush(timeout)`, `shutdown(timeout)`, and `close()` block the calling thread until they are done or their budget is spent. To do something else meanwhile, call them on a virtual thread.

```mermaid
stateDiagram-v2
    [*] --> New: build
    New --> Starting: start
    Starting --> Running: downstream ready, then inputs
    Starting --> Closed: failure and rollback
    New --> Closed: shutdown before start
    Running --> Closed: stop inputs and drain toward exporters
    Closed --> [*]
```

Startup runs downstream first: every component starts after the components it delivers to. Failure rolls back every created component, including the failed component and components not yet started. Rollback uses the configured shutdown budget in addition to the startup budget. Shutdown runs upstream first so input stops before downstream resources are released, and cleanup continues after a component failure.

`close()` uses the configured shutdown budget. The first shutdown reports what went wrong as a `GatewayLifecycleException`, which names the component; a later one only waits for the first to end. The runtime cannot restart after closing.

The runtime calls each component on a virtual thread and never makes two lifecycle calls on it at once. It tells a component a little less than the time that is left, so that one that runs out of time can still report what became of its telemetry. A start that exceeds the deadline is interrupted. A flush or shutdown that does so keeps running after its caller has been told, because Java cannot stop code that does not cooperate. Choose components that cooperate with these budgets, and close SDK providers before their [borrowed inputs](sdk-integration.md#ownership-and-results).
