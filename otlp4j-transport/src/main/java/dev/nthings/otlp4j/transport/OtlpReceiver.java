package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.transport.internal.server.OtlpServer;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

/// Receives telemetry over OTLP, for an application that owns the receiver. In a gateway, use
/// [OtlpReceiverFactory].
public final class OtlpReceiver implements AutoCloseable {

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final OtlpServer server;

    OtlpReceiver(ComponentId id, OtlpReceiverConfig config, SignalConsumers consumers, ComponentContext context) {
        this.server = new OtlpServer(id, config, consumers, context);
    }

    /// A receiver builder, for OTLP/gRPC on localhost port 4317 unless configured otherwise. Building a receiver
    /// binds no port.
    public static Builder builder() {
        return new Builder();
    }

    /// Binds the port and starts serving. Calls after the first successful start change nothing.
    ///
    /// @throws IllegalStateException when the port cannot be bound, and after a shutdown
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public OtlpReceiver start() {
        try {
            server.start();
        } catch (IOException failure) {
            throw new IllegalStateException("failed to start receiver", failure);
        }
        return this;
    }

    public boolean isStarted() {
        return server.isStarted();
    }

    /// The bound port, or `0` before the start.
    public int port() {
        return server.port();
    }

    /// Stops serving and waits for the requests in flight.
    ///
    /// @throws TimeoutException when they outlast `timeout`; they are still answered, for up to 30 seconds
    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        server.shutdown(TimeBudget.of(timeout));
    }

    /// Shuts down within ten seconds.
    @Override
    public void close() {
        Closing.within(CLOSE_TIMEOUT, this::shutdown);
    }

    /// Builds an [OtlpReceiver].
    public static final class Builder {

        private OtlpReceiverConfig config = OtlpReceiverConfig.defaults();
        private final SignalConsumers.Builder routes = SignalConsumers.builder();
        private ComponentId id = ComponentId.parse("otlp");
        private Clock clock = Clock.systemUTC();
        private GatewayMetrics metrics = GatewayMetrics.noop();
        private GatewayTracing tracing = GatewayTracing.noop();

        private Builder() {}

        /// The transport settings; [OtlpReceiverConfig#defaults()] when not set.
        public Builder config(OtlpReceiverConfig config) {
            this.config = Objects.requireNonNull(config, "config");
            return this;
        }

        /// Sets who gets the telemetry of a signal. That of a signal without a route is refused, and its sender may
        /// send it again.
        public <T> Builder route(SignalDescriptor<T> signal, SignalConsumer<T> consumer) {
            routes.add(signal, consumer);
            return this;
        }

        /// The id the receiver's results, metrics and spans are attributed to; `otlp` when not set.
        public Builder componentId(ComponentId id) {
            this.id = Objects.requireNonNull(id, "id");
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        /// Where the receiver reports its metrics; nowhere when not set.
        public Builder metrics(GatewayMetrics metrics) {
            this.metrics = Objects.requireNonNull(metrics, "metrics");
            return this;
        }

        /// Where the receiver records a span for each request; nowhere when not set.
        public Builder tracing(GatewayTracing tracing) {
            this.tracing = Objects.requireNonNull(tracing, "tracing");
            return this;
        }

        public OtlpReceiver build() {
            return new OtlpReceiver(id, config, routes.build(), new ComponentContext(metrics, tracing, clock));
        }
    }
}
