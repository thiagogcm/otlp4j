package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.event.Level;

/// Logs while an exporter does not get through to its destination, and once when it does again.
final class OutageLog {

    /// @param since when the first export failed
    private record Outage(long since, LongAdder failures) {}

    private final Logger log;
    private final ComponentId exporter;
    private final String destination;
    private final LongSupplier nanoTime;
    private final LogThrottle throttle = new LogThrottle();
    private final AtomicReference<@Nullable Outage> outage = new AtomicReference<>();

    OutageLog(Logger log, ComponentId exporter, OtlpExporterConfig config, LongSupplier nanoTime) {
        this.log = log;
        this.exporter = exporter;
        this.destination = config.host() + ":" + config.port();
        this.nanoTime = nanoTime;
    }

    /// Takes note of an export that ended with `result`, or null when it was cancelled.
    void ended(@Nullable DeliveryResult result) {
        switch (result) {
            case DeliveryResult.Rejected rejected when rejected.reason() == DeliveryReason.DOWNSTREAM
                    || rejected.reason() == DeliveryReason.TIMEOUT -> failed(rejected);
            case DeliveryResult.Accepted _, DeliveryResult.Partial _ -> delivered();
            // A failure of this side says nothing about the destination.
            case DeliveryResult.Rejected _ -> { }
            case null -> { }
        }
    }

    private void failed(DeliveryResult.Rejected rejected) {
        var current = outage.updateAndGet(
                known -> known != null ? known : new Outage(nanoTime.getAsLong(), new LongAdder()));
        current.failures().increment();
        throttle.warn(log).log("exporter {} could not deliver {} to {}: {} (failures in a row: {})", exporter,
                rejected.provenance().signal(), destination, rejected.message(), current.failures().sum());
    }

    private void delivered() {
        if (outage.get() == null) {
            return;
        }
        var ended = outage.getAndSet(null);
        if (ended == null) {
            return;
        }
        var lasted = Duration.ofNanos(nanoTime.getAsLong() - ended.since());
        // One request that fails among others that do not is no outage.
        log.atLevel(lasted.compareTo(LogThrottle.INTERVAL) < 0 ? Level.DEBUG : Level.INFO).log(
                "exporter {} delivers to {} again, after {} failed exports in {} s",
                exporter, destination, ended.failures().sum(), lasted.toSeconds());
    }
}
