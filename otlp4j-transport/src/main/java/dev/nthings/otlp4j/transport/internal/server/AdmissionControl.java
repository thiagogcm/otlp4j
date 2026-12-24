package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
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
            synchronized (AdmissionControl.this) {
                var more = total - size;
                if (closed || more <= 0) {
                    return;
                }
                if (maxBytes > 0 && bytes + more > maxBytes && requests > 1) {
                    close();
                    throw refusal();
                }
                size = total;
                bytes += more;
            }
        }

        /// `body`, which has arrived, as a stream that reserves room for what is read from it beyond the bytes
        /// that arrived. It fails with an [AtCapacityException] when there is none.
        InputStream reserving(InputStream body) {
            return new FilterInputStream(body) {

                private long total;

                @Override
                public int read() throws IOException {
                    var next = super.read();
                    if (next != -1) {
                        reserve(++total);
                    }
                    return next;
                }

                @Override
                public int read(byte[] into, int offset, int length) throws IOException {
                    var count = super.read(into, offset, length);
                    if (count > 0) {
                        total += count;
                        reserve(total);
                    }
                    return count;
                }
            };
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
