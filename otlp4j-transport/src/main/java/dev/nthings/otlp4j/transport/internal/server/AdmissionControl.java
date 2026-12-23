package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.Nullable;

/// Caps the requests and the decoded bytes that a receiver has in flight, across its connections, and
/// reports them. A cap of `0` is no cap.
///
/// A request is always admitted when no other is in flight, so one larger than the byte cap gets through.
final class AdmissionControl implements AutoCloseable {

    private final int maxRequests;
    private final long maxBytes;
    private final @Nullable Duration retryAfter;
    private final GatewayMetrics.LongCounter rejected;
    private final List<GatewayMetrics.Registration> gauges;
    private int requests;
    private long bytes;

    AdmissionControl(OtlpReceiverConfig config, GatewayMetrics telemetry, ComponentId receiver) {
        this.maxRequests = config.maxInFlightRequests();
        this.maxBytes = config.maxInFlightBytes();
        this.retryAfter = config.throttleRetryAfter();
        var attributes = GatewayMetrics.attributes(receiver);
        this.rejected = telemetry.counter("otlp4j.receiver.admission.rejected", "{request}",
                "requests rejected at admission because the receiver was at capacity", attributes);
        this.gauges = List.of(
                telemetry.gauge("otlp4j.receiver.admission.in_flight.requests", "{request}",
                        "decoded export requests currently admitted and in flight", attributes, this::inFlightRequests),
                telemetry.gauge("otlp4j.receiver.admission.in_flight.bytes", "By",
                        "decoded request bytes currently admitted and in flight", attributes, this::inFlightBytes));
    }

    /// Admits a request of `size` decoded bytes, or returns null when the receiver is at capacity.
    synchronized @Nullable Permit tryAcquire(long size) {
        var full = maxRequests > 0 && requests >= maxRequests || maxBytes > 0 && bytes + size > maxBytes;
        if (full && requests > 0) {
            rejected.add(1);
            return null;
        }
        requests++;
        bytes += size;
        return new Permit(size);
    }

    private synchronized void release(long size) {
        requests--;
        bytes -= size;
    }

    /// The wait to ask of a client that was refused, or null for none.
    @Nullable Duration retryAfter() {
        return retryAfter;
    }

    synchronized int inFlightRequests() {
        return requests;
    }

    synchronized long inFlightBytes() {
        return bytes;
    }

    /// Stops reporting what is in flight.
    @Override
    public void close() {
        gauges.forEach(GatewayMetrics.Registration::close);
    }

    /// The place of one admitted request, given back by the first [#close()].
    final class Permit implements AutoCloseable {

        private final long size;
        private final AtomicBoolean released = new AtomicBoolean();

        private Permit(long size) {
            this.size = size;
        }

        @Override
        public void close() {
            if (released.compareAndSet(false, true)) {
                release(size);
            }
        }
    }
}
