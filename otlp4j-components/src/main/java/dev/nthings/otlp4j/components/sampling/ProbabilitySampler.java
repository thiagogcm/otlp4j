package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.TracesData;

/// A processor that keeps a share of the traces and drops the others, type `probability_sampler`. The trace id alone
/// decides, so every span of a trace gets the same decision, in this gateway and in any other with the same ratio.
///
/// ```java
/// gateway.traces().from(in).via(ProbabilitySampler.keep(0.1)).to(out);
/// ```
///
/// It follows the consistent probability sampling of OpenTelemetry. Each span it keeps carries the ratio in its trace
/// state, as in `ot=th:e666`, for the backend to estimate how many spans it stands for. A span that already carries a
/// lower ratio was sampled before and is kept with that ratio, so the share is one of the traces that were created, not
/// of those that arrive.
///
/// @param ratio the share of the traces to keep, above 0 and at most 1
public record ProbabilitySampler(double ratio) implements ProcessorFactory<TracesData> {

    /// @throws IllegalArgumentException for a ratio out of range
    public ProbabilitySampler {
        Threshold.of(ratio);
    }

    /// Keeps `ratio` of the traces, such as 0.1 for one in ten.
    public static ProbabilitySampler keep(double ratio) {
        return new ProbabilitySampler(ratio);
    }

    @Override
    public String type() {
        return "probability_sampler";
    }

    @Override
    public Processor<TracesData> create(
            ComponentContext ctx, Signal<TracesData> signal, Downstream<TracesData> next) {
        return new ProbabilitySamplerProcessor(ctx, Threshold.of(ratio), next);
    }
}
