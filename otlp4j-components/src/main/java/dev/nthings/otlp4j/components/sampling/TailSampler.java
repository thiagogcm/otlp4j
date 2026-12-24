package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;

/// A processor that holds the spans of a trace until the trace is likely complete, and then keeps or drops it as a
/// whole, type `tail_sampler`. The first rule whose condition the trace meets decides:
///
/// ```java
/// var sampler = TailSampler.of(
///                 TraceRule.keep("errors", TraceMatch.hasError()),
///                 TraceRule.keep("slow", TraceMatch.lastsAtLeast(Duration.ofSeconds(2))))
///         .withRemainder(0.05);
/// gateway.traces().from(in).via(sampler).to(out);
/// ```
///
/// Spans are acknowledged once they are held in memory. A span that arrives after the decision about its trace follows
/// that decision. All spans of a trace must reach the same sampler, so replicas of a gateway need a load balancer that
/// distributes by trace id.
///
/// @param rules               the rules in order, at least one, with distinct names
/// @param remainder           the share to keep of the traces that meet no rule, from 0 to 1. It counts as in
///                            [ProbabilitySampler]
/// @param decisionWait        how long after its first span a trace is decided at the latest, positive
/// @param rootWait            how long after its root span a trace is decided, positive
/// @param capacityBytes       about how much heap the held spans may take, positive. When it is full, the oldest traces
///                            are decided early
/// @param rememberedDecisions about how many traces the decision is remembered for spans that arrive later, not negative
public record TailSampler(
        List<TraceRule> rules,
        double remainder,
        Duration decisionWait,
        Duration rootWait,
        long capacityBytes,
        int rememberedDecisions)
        implements ProcessorFactory<TracesData> {

    /// The name of the rule for traces that meet no other, in the metrics.
    static final String REMAINDER = "remainder";

    /// @throws IllegalArgumentException for a value out of range, or rules that share a name
    public TailSampler {
        rules = List.copyOf(rules);
        if (rules.isEmpty()) {
            throw new IllegalArgumentException("a tail sampler needs a rule");
        }
        var names = new HashSet<>(List.of(REMAINDER));
        for (var rule : rules) {
            if (!names.add(rule.name())) {
                throw new IllegalArgumentException("the rule name " + rule.name() + " is taken");
            }
        }
        Threshold.ofShare(remainder);
        if (!decisionWait.isPositive()) {
            throw new IllegalArgumentException("decisionWait must be positive, got " + decisionWait);
        }
        if (!rootWait.isPositive()) {
            throw new IllegalArgumentException("rootWait must be positive, got " + rootWait);
        }
        if (capacityBytes < 1) {
            throw new IllegalArgumentException("capacityBytes must be >= 1, got " + capacityBytes);
        }
        if (rememberedDecisions < 0) {
            throw new IllegalArgumentException("rememberedDecisions must be >= 0, got " + rememberedDecisions);
        }
    }

    /// A sampler that drops what meets no rule. It decides 10 seconds after the root span or 30 seconds after the first
    /// one, holds up to 64 MiB, and remembers 100,000 decisions.
    ///
    /// @param rules the rules, of which the first whose condition a trace meets decides
    public static TailSampler of(TraceRule... rules) {
        return new TailSampler(
                List.of(rules), 0, Duration.ofSeconds(30), Duration.ofSeconds(10), 64L * 1024 * 1024, 100_000);
    }

    /// Sets the share to keep of the traces that meet no rule.
    public TailSampler withRemainder(double ratio) {
        return new TailSampler(rules, ratio, decisionWait, rootWait, capacityBytes, rememberedDecisions);
    }

    /// Sets how long after its first span a trace is decided at the latest. It counts for traces whose root span does not
    /// arrive.
    public TailSampler withDecisionWait(Duration wait) {
        return new TailSampler(rules, remainder, wait, rootWait, capacityBytes, rememberedDecisions);
    }

    /// Sets how long after its root span a trace is decided. The root usually ends last, so the wait is for spans that
    /// are still on their way from other services.
    public TailSampler withRootWait(Duration wait) {
        return new TailSampler(rules, remainder, decisionWait, wait, capacityBytes, rememberedDecisions);
    }

    public TailSampler withCapacityBytes(long capacityBytes) {
        return new TailSampler(rules, remainder, decisionWait, rootWait, capacityBytes, rememberedDecisions);
    }

    public TailSampler withRememberedDecisions(int traces) {
        return new TailSampler(rules, remainder, decisionWait, rootWait, capacityBytes, traces);
    }

    @Override
    public String type() {
        return "tail_sampler";
    }

    @Override
    public Processor<TracesData> create(
            ComponentContext ctx, Signal<TracesData> signal, Downstream<TracesData> next) {
        return new TailSamplerProcessor(ctx, this, next);
    }
}
