package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.time.Duration;
import java.util.List;
import org.jspecify.annotations.Nullable;

/// Caps the requests and the bytes that a receiver has in flight, across its connections, and reports them. A
/// cap of `0` is no cap.
///
/// A request is admitted before its body arrives, which then reserves room for every part that does. One that is
/// compressed goes on reserving while it is decompressed, since a few compressed bytes can stand for many. A
/// request that finds no room left gives its place back.
///
/// A request that is alone in flight always gets room, so one larger than the byte cap gets through.
final class AdmissionControl implements AutoCloseable {

    private static final long STEP_BYTES = 64 * 1024;

    private final int maxRequests;
    private final long maxBytes;
    private final @Nullable Duration retryAfter;
    private final GatewayMetrics.LongCounter rejected;
    private final List<GatewayMetrics.Registration> gauges;
    private int requests;
    private long bytes;

    AdmissionControl(ReceiverSettings settings, GatewayMetrics metrics, ComponentId receiver) {
        this.maxRequests = settings.maxInFlightRequests();
        this.maxBytes = settings.maxInFlightBytes();
        this.retryAfter = settings.retryAfter();
        var attributes = GatewayMetrics.attributes(receiver);
        this.rejected = metrics.counter("otlp4j.receiver.admission.rejected", "{request}",
                "requests rejected at admission because the receiver was at capacity", attributes);
        this.gauges = List.of(
                metrics.gauge("otlp4j.receiver.admission.in_flight.requests", "{request}",
                        "export requests currently admitted and in flight", attributes, this::inFlightRequests),
                metrics.gauge("otlp4j.receiver.admission.in_flight.bytes", "By",
                        "request bytes that have arrived, or been decompressed, and are in flight", attributes,
                        this::inFlightBytes));
    }

    /// Admits a request, whose body has yet to arrive.
    ///
    /// @throws AtCapacityException when a cap is reached already
    synchronized Permit admit() throws AtCapacityException {
        if (maxRequests > 0 && requests >= maxRequests || maxBytes > 0 && bytes >= maxBytes) {
            throw refusal();
        }
        requests++;
        return new Permit();
    }

    private AtCapacityException refusal() {
        rejected.add(1);
        return new AtCapacityException();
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

    /// The place of one admitted request and the room for its body, given back by the first [#close()].
    final class Permit implements AutoCloseable {

        private long size;
        private boolean closed;

        private Permit() {}

        /// Reserves room for `total` bytes of the body, which include those it has room for already. Once the
        /// permit is closed this does nothing.
        ///
        /// @throws AtCapacityException when there is none, which closes this permit. Of several requests that
        ///                             compete for the last room, one therefore always gets it
        void reserve(long total) throws AtCapacityException {
            reserve(total, total);
        }

        /// As [#reserve(long)], for a body that is still arriving in parts. For a large one it reserves some room
        /// ahead while there is any, so that not every part of every request competes for the lock.
        ///
        /// @param most the largest that the body may become, and so at least `total`
        void reserveAhead(long total, long most) throws AtCapacityException {
            var ahead = total < STEP_BYTES ? total : Math.min(most, Math.ceilDiv(total, STEP_BYTES) * STEP_BYTES);
            reserve(total, ahead);
        }

        private void reserve(long total, long ahead) throws AtCapacityException {
            // One thread at a time reads the body, so what it reserved before it sees without the lock.
            if (total <= size) {
                return;
            }
            synchronized (AdmissionControl.this) {
                if (closed) {
                    return;
                }
                if (maxBytes > 0 && bytes + total - size > maxBytes && requests > 1) {
                    close();
                    throw refusal();
                }
                var reserved = maxBytes > 0 && bytes + ahead - size > maxBytes ? total : ahead;
                bytes += reserved - size;
                size = reserved;
            }
        }

        @Override
        public void close() {
            synchronized (AdmissionControl.this) {
                if (!closed) {
                    closed = true;
                    requests--;
                    bytes -= size;
                }
            }
        }
    }
}
