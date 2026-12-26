package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import dev.nthings.otlp4j.model.TracesData;
import java.util.HashMap;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Decides about traces by the rules of a sampler, and counts what each rule decided.
final class RuleBook {

    private static final Logger log = LoggerFactory.getLogger(RuleBook.class);

    private final class Entry {

        final TraceRule rule;
        final Threshold threshold;
        final GatewayMetrics.LongCounter kept;
        final GatewayMetrics.LongCounter dropped;

        Entry(TraceRule rule, GatewayMetrics metrics) {
            this.rule = rule;
            this.threshold = Threshold.ofShare(rule.ratio());
            this.kept = counter(metrics, "kept");
            this.dropped = counter(metrics, "dropped");
        }

        private GatewayMetrics.LongCounter counter(GatewayMetrics metrics, String decision) {
            var attributes = new HashMap<>(GatewayMetrics.attributes(sampler, Signal.TRACES));
            attributes.put("otlp4j.rule", rule.name());
            attributes.put("otlp4j.decision", decision);
            return metrics.counter("otlp4j.sampler.traces", "{trace}", "traces a rule decided about", attributes);
        }

        boolean matches(TracesData trace) {
            try {
                return rule.condition().test(trace);
            } catch (Throwable failure) {
                // Whatever went wrong, a trace without a decision would hold up all that follow it.
                failures.warn(log).setCause(failure)
                        .log("Rule {} of tail sampler {} failed and counts as not met", rule.name(), sampler);
                return false;
            }
        }
    }

    private final ComponentId sampler;
    private final LogThrottle failures = new LogThrottle();
    private final List<Entry> entries;
    private final Entry remainder;

    RuleBook(ComponentContext ctx, TailSampler settings) {
        this.sampler = ctx.id();
        this.entries = settings.rules().stream().map(rule -> new Entry(rule, ctx.metrics())).toList();
        this.remainder = new Entry(
                TraceRule.keep(TailSampler.REMAINDER, settings.remainder(), _ -> true), ctx.metrics());
    }

    /// The threshold that a trace is kept with, or [Threshold#ALL] when it is dropped.
    Threshold decide(TracesData trace) {
        var entry = entryFor(trace);
        var kept = entry.threshold.keeps(SpanSampling.randomness(trace));
        (kept ? entry.kept : entry.dropped).add(1);
        return kept ? entry.threshold : Threshold.ALL;
    }

    private Entry entryFor(TracesData trace) {
        for (var entry : entries) {
            if (entry.matches(trace)) {
                return entry;
            }
        }
        return remainder;
    }
}
