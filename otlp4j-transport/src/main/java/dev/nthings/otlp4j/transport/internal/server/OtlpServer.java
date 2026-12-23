package dev.nthings.otlp4j.transport.internal.server;

import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// The lifecycle of a receiver's server, whichever protocol it speaks.
public final class OtlpServer {

    private static final Logger log = LoggerFactory.getLogger(OtlpServer.class);

    /// How long requests in flight may take to finish once shutdown begins, however long the caller
    /// waits.
    private static final Duration DRAIN_WINDOW = Duration.ofSeconds(30);

    private final ComponentId id;
    private final OtlpReceiverConfig config;
    private final SignalConsumers consumers;
    private final GatewayMetrics telemetry;
    private final Clock clock;
    private final CountDownLatch stopped = new CountDownLatch(1);

    private @Nullable WireServer server;
    private @Nullable AdmissionControl admission;
    private boolean stopping;

    /// Builds a server; it acquires network resources only on [#start()].
    ///
    /// @param clock the clock request deadlines are measured on
    public OtlpServer(ComponentId id, OtlpReceiverConfig config, SignalConsumers consumers,
            GatewayMetrics telemetry, Clock clock) {
        this.id = id;
        this.config = config;
        this.consumers = consumers;
        this.telemetry = telemetry;
        this.clock = clock;
    }

    /// Binds the port and starts serving. Idempotent until shutdown begins.
    ///
    /// @throws IOException when the port cannot be bound
    public synchronized void start() throws IOException {
        if (stopping) {
            throw new IllegalStateException("server is already stopped");
        }
        if (server != null) {
            return;
        }
        var control = new AdmissionControl(config, telemetry, id);
        try {
            var endpoints = SignalCodec.values().stream()
                    .<ExportEndpoint<?, ?, ?>>map(codec -> endpoint(codec, control))
                    .toList();
            var starting = wireServer(endpoints);
            starting.start();
            server = starting;
        } catch (IOException | RuntimeException | Error failure) {
            control.close();
            throw failure;
        }
        admission = control;
        keepProcessRunning();
        log.info("OTLP server ({}) listening on port {}", config.protocol(), server.port());
    }

    private WireServer wireServer(List<ExportEndpoint<?, ?, ?>> endpoints) {
        return switch (config.protocol()) {
            case GRPC -> new GrpcServer(config, endpoints);
            case HTTP_PROTOBUF -> new HttpServer(config, endpoints);
        };
    }

    private <T, REQ extends MessageLite, RESP extends MessageLite> ExportEndpoint<T, REQ, RESP> endpoint(
            SignalCodec<T, REQ, RESP> codec, AdmissionControl admission) {
        var signal = codec.descriptor();
        var consumer = consumers.signals().contains(signal) ? consumers.consumer(signal) : null;
        return new ExportEndpoint<>(codec, new SignalSource<>(signal, id, consumer, telemetry), admission, clock);
    }

    /// Lets the main method of an application start a receiver and return. The network threads do not
    /// keep the process running, as they are daemon threads.
    private void keepProcessRunning() {
        Thread.ofPlatform().name("otlp-server-" + id).daemon(false).start(() -> {
            try {
                stopped.await();
            } catch (InterruptedException e) {
                // Nobody owns this thread but the process, which is free to end.
            }
        });
    }

    /// Whether the server has started and shutdown has not begun.
    public synchronized boolean isStarted() {
        return server != null && !stopping;
    }

    /// The bound port, or `0` before the server has started.
    public synchronized int port() {
        return server == null ? 0 : server.port();
    }

    /// Stops serving, and waits until the port and every connection are closed. The requests in flight get
    /// a drain window of their own, which goes on when the budget is spent before it. A second call only
    /// waits for the first.
    ///
    /// @throws TimeoutException when the server was still draining at the end of the budget
    public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
        beginShutdown();
        if (!stopped.await(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("requests in flight did not end before the shutdown deadline");
        }
    }

    private synchronized void beginShutdown() {
        if (stopping) {
            return;
        }
        stopping = true;
        if (server == null) {
            stopped.countDown();
            return;
        }
        admission.close();
        Thread.ofVirtual().name("otlp-server-shutdown-" + id).start(() -> {
            try {
                server.stop(DRAIN_WINDOW);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                stopped.countDown();
            }
        });
    }
}
