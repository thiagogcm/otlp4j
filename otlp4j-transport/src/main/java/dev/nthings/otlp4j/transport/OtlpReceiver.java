package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.internal.server.OtlpServer;
import dev.nthings.otlp4j.transport.internal.server.SignalSource;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;

/** An owned OTLP receiver runtime backed by one server. */
public final class OtlpReceiver implements AutoCloseable {

    private static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final OtlpServer server;

    private OtlpReceiver(OtlpServer server) {
        this.server = server;
    }

    /** Returns a receiver builder, serving OTLP/gRPC on localhost port 4317 unless configured otherwise. */
    public static Builder builder() {
        return new Builder();
    }

    /** Starts the socket synchronously. Calls after a successful start are idempotent. */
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

    public int port() {
        return server.port();
    }

    /**
     * Stops serving and waits for the requests in flight.
     *
     * @throws TimeoutException when they outlast {@code timeout}; they are still answered, for as long as
     *     the server's own drain window lasts
     */
    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        server.shutdown(TimeBudget.of(timeout));
    }

    /** Shuts down within ten seconds. */
    @Override
    public void close() {
        Closing.within(DEFAULT_CLOSE_TIMEOUT, this::shutdown);
    }

    /**
     * Builds an owned receiver from its {@link OtlpReceiverConfig}, the one place its transport
     * settings live, plus a consumer per routed signal.
     */
    public static final class Builder {

        private OtlpReceiverConfig config = OtlpReceiverConfig.defaults();
        private final Map<SignalDescriptor<?>, SignalConsumer<?>> routes = new LinkedHashMap<>();
        private ComponentId id = ComponentId.parse("otlp");
        private Clock clock = Clock.systemUTC();
        private GatewayMetrics telemetry = GatewayMetrics.noop();

        private Builder() {}

        /** The transport settings; {@link OtlpReceiverConfig#defaults()} when not set. */
        public Builder config(OtlpReceiverConfig config) {
            this.config = Objects.requireNonNull(config, "config");
            return this;
        }

        public <T> Builder route(SignalDescriptor<T> signal, SignalConsumer<T> consumer) {
            routes.put(
                    Objects.requireNonNull(signal, "signal"),
                    Objects.requireNonNull(consumer, "consumer"));
            return this;
        }

        public Builder componentId(ComponentId id) {
            this.id = Objects.requireNonNull(id, "id");
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public Builder telemetry(GatewayMetrics telemetry) {
            this.telemetry = Objects.requireNonNull(telemetry, "telemetry");
            return this;
        }

        public OtlpReceiver build() {
            var sources = new HashMap<SignalDescriptor<?>, SignalSource<?>>();
            for (var signal : SignalDescriptor.values()) {
                sources.put(signal, source(signal));
            }
            // Constructing the server does not bind a port or start a thread.
            return new OtlpReceiver(new OtlpServer(
                    id, config, (context, payload) -> dispatch(sources, context, payload), telemetry, clock));
        }

        @SuppressWarnings("unchecked")
        private <T> SignalSource<T> source(SignalDescriptor<T> signal) {
            return new SignalSource<>(signal, id, (SignalConsumer<T>) routes.get(signal), telemetry);
        }

        @SuppressWarnings("unchecked")
        private static <T> CompletionStage<DeliveryResult> dispatch(
                Map<SignalDescriptor<?>, SignalSource<?>> sources, ConsumeContext context, Payload<T> payload) {
            Objects.requireNonNull(context, "context");
            return ((SignalSource<T>) sources.get(payload.signal())).dispatch(context, payload);
        }
    }
}
