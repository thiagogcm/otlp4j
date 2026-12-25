# Sampling traces

Sampling keeps some of the traces and drops the others, so that the backend stores less and still shows how requests behave. The samplers are in `otlp4j-components`. Place one in a trace [pipeline](pipelines.md) or [gateway](gateways.md) with `via(...)`.

| Sampler | Decides by | Holds | Use it when |
| --- | --- | --- | --- |
| [`ProbabilitySampler`](#keep-a-share-of-the-traces) | The trace id | Nothing | A share of the traces is enough, or the gateway has several replicas |
| [`TailSampler`](#decide-on-whole-traces) | The spans of the whole trace | Spans in memory until the decision | You need every failed or slow trace |

## Keep a share of the traces

`ProbabilitySampler` decides by the trace id. This gateway keeps one trace in ten:

```java
import dev.nthings.otlp4j.components.sampling.ProbabilitySampler;

gateway.traces().from(receiver).via(ProbabilitySampler.keep(0.10)).to(backend);
```

- **Traces stay whole.** Every span of a trace gets the same decision, whichever request brings it and whichever replica of the gateway receives it.
- **Ratios nest.** A trace that is kept at 10% is also kept at 50%. Two gateways with different ratios therefore agree on the traces that both keep.
- **Nothing is held.** The sampler decides each request as it arrives and keeps no state.

The rules are those of [consistent probability sampling](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/trace/tracestate-probability-sampling.md) in OpenTelemetry, whose status is Development. An SDK or a Collector that follows them with the same ratio reaches the same decisions.

### What the ratio counts

The ratio is the share of the traces that were created, not of those that arrive. The sampler writes it into the trace state of each span it keeps, and reads there what an earlier sampler wrote. With `keep(0.10)`:

| Before the gateway | Kept of the arriving traces | Kept of the created traces | Written |
| --- | --- | --- | --- |
| Not sampled | 10% | 10% | 10%, as `ot=th:e666` |
| Sampled at 50%, and recorded | 20% | 10% | 10%, as `ot=th:e666` |
| Sampled at 5%, and recorded | 100% | 5% | Nothing. The 5% stays |

A backend that reads the recorded ratio can estimate totals: a span kept at 10% stands for ten spans.

### Samplers that record nothing

The sampler cannot know about an earlier sampler that leaves no record, and treats its spans as if they had not been sampled. The recorded ratio is then too high.

Ratio samplers of SDKs that predate these rules need more care, because they decide from the same part of the trace id. At 5% or more the effect is small. Below 1% the gateway can keep far too many or far too few of the remaining traces, and even none. In that case, sample in one place only: in the SDK or in the gateway.

## Decide on whole traces

Whether a trace failed or was slow is known only at its end. `TailSampler` holds the spans of each trace until the trace is likely complete, and then keeps or drops all of them. This one keeps the failed and the slow traces, half of the checkout traces, and 5% of the rest:

```java
import dev.nthings.otlp4j.components.sampling.TailSampler;
import dev.nthings.otlp4j.components.sampling.TraceMatch;
import dev.nthings.otlp4j.components.sampling.TraceRule;
import java.time.Duration;

var sampler = TailSampler.of(
                TraceRule.drop("health", TraceMatch.anySpan(span -> span.name().equals("GET /health"))),
                TraceRule.keep("errors", TraceMatch.hasError()),
                TraceRule.keep("slow", TraceMatch.lastsAtLeast(Duration.ofSeconds(2))),
                TraceRule.keep("checkout", 0.5, TraceMatch.resourceAttribute("service.name", "checkout")))
        .withRemainder(0.05);
gateway.traces().from(receiver).via(sampler).to(backend);
```

### Rules

The first rule whose condition the trace meets decides, so put exceptions first. Above, a failed health check is dropped. A trace that meets no rule is kept with the ratio of `withRemainder`, and dropped without that setting.

| Condition | Met when |
| --- | --- |
| `TraceMatch.hasError()` | A span has the status `ERROR` |
| `TraceMatch.lastsAtLeast(duration)` | That much time passes between the start of the first span and the end of the last |
| `TraceMatch.anySpan(predicate)` | A span meets your predicate |
| `TraceMatch.resourceAttribute(key, value)` | A span comes from a resource with that string attribute |
| Any `Predicate<TracesData>` | Your code says so, as in `trace -> trace.spanCount() > 500` |

Combine conditions with `and`, `or`, and `negate`. They run one after another while the sampler decides, so they must not wait for anything. A condition that throws counts as not met, and the sampler logs a warning.

A ratio in a rule [counts](#what-the-ratio-counts) as in `ProbabilitySampler`, and is recorded in the same way. A trace that a rule keeps without a ratio stands for itself alone.

### When a trace is decided

Nothing announces the end of a trace. The sampler waits for the root span, which usually ends last, and then a little longer for spans on their way from other services:

```mermaid
stateDiagram-v2
    state "Held in memory" as Held
    state "Kept" as Kept
    state "Dropped" as Dropped
    [*] --> Held: First span
    Held --> Kept: Time is up, a rule keeps it
    Held --> Dropped: Time is up, no rule keeps it
    Kept --> Kept: Late span is delivered
    Dropped --> Dropped: Late span is dropped
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `withRootWait` | 10 seconds | The wait after the root span |
| `withDecisionWait` | 30 seconds | The longest wait after the first span, for traces whose root does not arrive |
| `withCapacityBytes` | 64 MiB | About how much heap the held spans may take |
| `withRememberedDecisions` | 100,000 traces | For how many traces the decision is remembered. That many take about 8 MB |
| `withRemainder` | 0 | The share to keep of the traces that meet no rule |

The waits count from the arrival of the spans, not from the times in them. For traces that take longer than 30 seconds, raise `withDecisionWait`, or they are decided by their first spans. A flush and a shutdown decide at once by what has arrived.

### Size the memory

A held span takes about 1 KB. Multiply the spans per second by the seconds they wait. The default capacity holds 6,000 spans per second for 10 seconds.

When the memory is full, the sampler decides the oldest traces early, so the wait becomes shorter and no span is lost. The metric [`otlp4j.sampler.early.traces`](metrics.md#instruments) counts them. If it rises, raise the capacity, shorten the waits, or place a `ProbabilitySampler` before the `TailSampler`.

### Delivery

The sampler acknowledges spans once it holds them, so a failure to deliver them never reaches their sender.

| Event | What happens |
| --- | --- |
| The next component refuses kept spans retryably | They stay in memory and are tried again |
| It keeps refusing until the memory is full | The sampler refuses new requests retryably |
| Its queue is smaller than the kept spans that leave together | They leave in smaller batches. A trace whose spans are too large on their own is lost |
| It rejects them permanently | They are lost. The next [flush report](delivery.md#flush-reports) or the shutdown reports it |
| The shutdown runs out of time | The kept spans that are left are lost, and the shutdown fails |
| The process crashes | The spans in memory are lost |

Kept spans carry the headers of the client that sent them, and spans of clients with different headers are delivered apart. A header whose value changes on every request, such as a request id, therefore makes deliveries small.

### Several replicas

Every span of a trace must reach the same sampler. With several replicas of the gateway, place a load balancer before them that distributes by trace id, such as the [load-balancing exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/loadbalancingexporter) of the Collector. Otherwise each replica decides by the spans it happens to get, and traces are stored in parts.

## Measure before you sample

[Span metrics](components.md#span-metrics) count the spans they get. To count every request, let them read the receiver in a pipeline of their own:

```java
import dev.nthings.otlp4j.components.connector.SpanMetrics;
import dev.nthings.otlp4j.components.sampling.ProbabilitySampler;

var spanMetrics = gateway.connector(SpanMetrics.defaults());
gateway.traces("measured").from(receiver).to(spanMetrics);
gateway.traces("sampled").from(receiver).via(ProbabilitySampler.keep(0.10)).to(backend);
gateway.metrics().from(spanMetrics).to(backend);
```

## Results and cost

- **Dropping is a policy and not a loss.** The sender gets `Accepted` for spans that are dropped. For those that `ProbabilitySampler` keeps, it gets the answer of the next component. Flush reports do not count dropped spans. The metric [`otlp4j.processor.dropped.items`](metrics.md#instruments) does.
- **Every request is decoded.** A sampler reads each span, so a request that the gateway would otherwise forward [without decoding it](architecture.md#payloads-and-wire-fidelity) is decoded, and what remains is encoded again.
- **A span without a trace id is kept as it is,** because nothing tells which trace it belongs to.
