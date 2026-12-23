package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/// The items a component delivered for one signal and how long each delivery took, both told apart by
/// [GatewayMetrics#OUTCOME]. The receiver and the exporter share it, so an outcome means the same on
/// both sides of a gateway and their item counts can be compared.
final class DeliveryMetrics {

    /// How a delivery ended, reported in lower case.
    enum Outcome { ACCEPTED, RETRYABLE, PERMANENT }

    private record Series(GatewayMetrics.LongCounter items, GatewayMetrics.DurationHistogram duration) {}

    private final Map<Outcome, Series> byOutcome = new EnumMap<>(Outcome.class);

    /// Registers `<prefix>.items` and `<prefix>.duration`.
    ///
    /// @param telemetry           the registry the instruments report to
    /// @param prefix              the instruments' common name
    /// @param itemsDescription    what the item counter counts
    /// @param durationDescription what the histogram times
    /// @param component           the component the instruments are attributed to
    /// @param signal              the signal they cover
    DeliveryMetrics(GatewayMetrics telemetry, String prefix, String itemsDescription, String durationDescription,
            ComponentId component, SignalDescriptor<?> signal) {
        for (var outcome : Outcome.values()) {
            var attributes = new HashMap<>(GatewayMetrics.attributes(component, signal));
            attributes.put(GatewayMetrics.OUTCOME, outcome.name().toLowerCase(Locale.ROOT));
            byOutcome.put(outcome, new Series(
                    telemetry.counter(prefix + ".items", "{item}", itemsDescription, attributes),
                    telemetry.durationHistogram(prefix + ".duration", durationDescription, attributes)));
        }
    }

    /// Records a delivery that ended with `result`. A partial success is an accepted delivery whose
    /// rejected items are permanent, because OTLP forbids sending them again.
    ///
    /// @param items  the items in the payload
    /// @param nanos  how long the delivery took
    /// @param result how it ended
    void record(long items, long nanos, DeliveryResult result) {
        switch (result) {
            case DeliveryResult.Accepted _ -> record(items, nanos, Outcome.ACCEPTED);
            case DeliveryResult.Partial partial -> {
                // The count comes from the destination, which may claim more than it was sent.
                var rejected = Math.min(partial.rejectedItems(), items);
                record(items - rejected, nanos, Outcome.ACCEPTED);
                count(rejected, Outcome.PERMANENT);
            }
            case DeliveryResult.Rejected rejected -> record(items, nanos,
                    rejected.disposition() == Disposition.RETRYABLE ? Outcome.RETRYABLE : Outcome.PERMANENT);
        }
    }

    /// Records a delivery whose items all ended with `outcome`.
    void record(long items, long nanos, Outcome outcome) {
        byOutcome.get(outcome).duration().record(nanos);
        count(items, outcome);
    }

    private void count(long items, Outcome outcome) {
        if (items > 0) {
            byOutcome.get(outcome).items().add(items);
        }
    }
}
