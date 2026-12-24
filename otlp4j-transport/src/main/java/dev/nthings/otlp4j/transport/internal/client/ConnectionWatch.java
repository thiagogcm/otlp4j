package dev.nthings.otlp4j.transport.internal.client;

import io.grpc.Attributes;
import io.grpc.CallOptions;
import io.grpc.ClientStreamTracer;
import io.grpc.Metadata;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;

/// Notices when the connection of a gRPC channel has gone silent without closing, for example because its host died
/// or a load balancer forgot it. The channel itself keeps using such a connection until TCP gives it up, which takes
/// about 15 minutes.
///
/// A connection is silent when an attempt on it times out and the endpoint has answered nothing since. One slow
/// request among others that are answered does not count. Keepalive pings would find a silent connection as well, but
/// by default a gRPC server closes a connection that sends them more often than every five minutes.
final class ConnectionWatch {

    /// How long a connection has to be silent. Without a minimum, attempts with a deadline too short for the endpoint
    /// would each open a connection.
    static final Duration ANSWER_LIMIT = Duration.ofSeconds(1);

    /// How long the channel may take to connect. It tries the addresses of the endpoint in turn, for up to 30 seconds
    /// each, and begins again with the first one when it is told to reconnect.
    static final Duration CONNECT_LIMIT = Duration.ofMinutes(2);

    private final Runnable reconnect;
    private final LongSupplier nanoTime;

    /// When the first request was sent that nothing has been answered after.
    private final AtomicReference<@Nullable Long> unanswered = new AtomicReference<>();

    /// When the first attempt began that timed out before there was a connection.
    private final AtomicReference<@Nullable Long> unconnected = new AtomicReference<>();

    /// @param reconnect has the channel use a new connection for the attempts to come
    ConnectionWatch(Runnable reconnect, LongSupplier nanoTime) {
        this.reconnect = reconnect;
        this.nanoTime = nanoTime;
    }

    /// Follows an attempt that begins now.
    Attempt attempt() {
        return new Attempt(nanoTime.getAsLong());
    }

    /// Traces one attempt, to learn when it gets a connection and when the endpoint answers it.
    final class Attempt extends ClientStreamTracer {

        private final long began;
        private volatile @Nullable Long sent;

        private Attempt(long began) {
            this.began = began;
        }

        /// The options for the call that makes the attempt.
        CallOptions traced(CallOptions options) {
            return options.withStreamTracerFactory(new Factory() {
                @Override
                public ClientStreamTracer newClientStreamTracer(StreamInfo info, Metadata headers) {
                    return Attempt.this;
                }
            });
        }

        @Override
        public void streamCreated(Attributes connection, Metadata headers) {
            var now = nanoTime.getAsLong();
            sent = now;
            unconnected.set(null);
            unanswered.compareAndSet(null, now);
        }

        @Override
        public void inboundHeaders(Metadata headers) {
            unanswered.set(null);
        }

        @Override
        public void inboundTrailers(Metadata trailers) {
            unanswered.set(null);
        }

        /// Reconnects if the attempt timed out because its connection is silent.
        void timedOut() {
            var sent = this.sent;
            if (sent != null) {
                reconnectAfter(ANSWER_LIMIT, unanswered, sent);
            } else {
                unconnected.compareAndSet(null, began);
                reconnectAfter(CONNECT_LIMIT, unconnected, began);
            }
        }

        /// @param waited since when the attempt has waited. A silence that began later is that of a newer connection.
        private void reconnectAfter(Duration limit, AtomicReference<@Nullable Long> silence, long waited) {
            var since = silence.get();
            if (since != null && since - waited <= 0 && nanoTime.getAsLong() - since >= limit.toNanos()
                    // Attempts that time out together reconnect once.
                    && silence.compareAndSet(since, null)) {
                reconnect.run();
            }
        }
    }
}
