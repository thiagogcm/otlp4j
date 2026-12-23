# Delivery and lifecycle

Telemetry changes hands several times between your application and a backend. Use this guide to interpret the result of a submission, to find out what was lost after it, and to start and stop a pipeline or gateway without losing telemetry.

The result of a call covers the way to the first component that takes responsibility for the telemetry, not the whole way to the backend. It is a guarantee of durable storage only where that component is a [queue on disk](queues.md#persistence).

## Submission results

Consumers return `CompletionStage<DeliveryResult>`. Results include `Provenance`, which identifies the component, kind, and signal responsible for the outcome.

| Result | Meaning | Caller action |
| --- | --- | --- |
| `Accepted` | The payload was handled, or a queue took responsibility for it | Continue. Flush to learn what a queue delivered |
| `Partial` | The destination rejected some items, or accepted all of them with a warning | Record it. Do not send the payload again |
| `Rejected` with `RETRYABLE` | The whole payload was refused, and sending it again may succeed | Send it again, after the wait that the result asks for |
| `Rejected` with `PERMANENT` | The whole payload was refused, and sending it again cannot help | Report or discard it |

`Rejected` also carries a reason, a message, an optional cause, an optional wait before the next try, and whether the failure happened downstream. Telemetry that a filter drops on purpose is `Accepted`.

`submit` completes as soon as every branch of the path has an answer:

- **An [exporter queue](queues.md)** answers once it holds the payload. A flush reports what became of it. The bundled OTLP exporter queues by default.
- **The [span metrics connector](components.md#delivery)** answers once it has counted the spans. It delivers their metrics later.
- **An exporter without a queue** answers with the result of the export.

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

`submit` throws when the pipeline or gateway is not running. A fatal `Error` of a component also reaches the caller. Every other failure becomes a rejection:

| Failure | Rejection |
| --- | --- |
| Undecodable payload | Permanent, reason `PROTOCOL_TRANSLATION` |
| `TimeoutException` | Retryable, reason `TIMEOUT` |
| Any other exception | Retryable, reason `LOCAL_FAILURE` |
| Null result or null stage | Permanent: the component has a defect |

An unknown failure is retryable, as in the OpenTelemetry Collector, because a permanent rejection tells the sender to drop the data. A component that knows better returns a permanent rejection itself.

## Request context and ownership

`ConsumeContext` carries client headers, a deadline, and the [spans](tracing.md#how-the-spans-connect) the telemetry comes from. Receivers capture it for each request, so processors can route and enforce admission rules.

A request that nobody waits for any more is cancelled by interrupting the thread that carries it. An exporter queue refuses a payload whose request is past its deadline. Once it has accepted a payload, neither affects it any more: the queue delivers it within the time budget of the exporter. A queue that batches keeps only the client headers it is [partitioned by](queues.md#batching). A queue that does not batch keeps those that the OTLP exporter [forwards](exporting.md#forward-client-headers).

## Flush reports

`flush(timeout)` waits until the queues have delivered what they had accepted, and reports what was lost on the way:

| Field | Counts or records |
| --- | --- |
| `rejectedItems` | Items that a destination rejected, or that a queue gave up |
| `droppedItems` | Items that the overflow policy of a queue discarded |
| `failedBatches` | Whole batches that were lost |
| `firstFailure` | The cause of the first loss, when known |
| `isSuccess()` | True when nothing was lost |

A flush that completes can report losses without throwing, so check the report. It does not repeat what a submission has already returned: a payload that a queue refused is still with its sender, so it is not a loss. The items of a failed batch are also counted in `rejectedItems` or `droppedItems`, so do not add the counters up.

A flush goes through the components from the inputs to the exporters, and each one delivers what it holds at that moment. Telemetry that is submitted meanwhile may or may not be included. To flush everything, stop the producers, wait for their submissions to complete, and then flush.

A flush that runs out of time throws and takes no losses with it. What its components still report afterwards goes into the next flush, or into the failure of the shutdown when no flush completed in between.

## Fan-out results

A payload that goes to several components is handed to each of them, and the results are combined into one. The components share the immutable payload, so a branch that replaces the batch does not affect the others.

| Results of the branches | Combined result |
| --- | --- |
| All accepted | `Accepted` |
| Some `Partial`, none `Rejected` | `Partial`, with the highest number of rejected items of any branch |
| Some retryable rejection, none permanent | Retryable `Rejected`, with the longest wait that any branch asked for |
| Some permanent rejection | Permanent `Rejected` |

**Duplicates.** When one branch accepts a payload and another refuses it, the combined result is a rejection. A sender that then sends the payload again delivers it twice to the branch that had accepted it, and the [span metrics connector](components.md#what-the-numbers-cover) counts it twice.

[Exporter queues](queues.md) avoid most of these duplicates. Each queue accepts and redelivers on its own, so a destination that is down does not cause a rejection. Only a full queue with the overflow policy `FAIL` does.

## Lifecycle and deadlines

`Pipeline` and `GatewayRuntime` start and stop their components. Their default `ServiceOptions` give the whole graph 30 seconds to start and 30 seconds to shut down. `start()`, `flush(timeout)`, `shutdown(timeout)`, and `close()` block the calling thread until they are done or their budget is spent. To do something else meanwhile, call them on a virtual thread.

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
