package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// The lifecycle of a receiver's server, whichever protocol it speaks.
///
/// **Internal.** Part of the transport layer.
public final class OtlpServer {

    private static final Logger log = LoggerFactory.getLogger(OtlpServer.class);

    /// How long requests in flight may take to finish once shutdown begins, however long the caller
    /// waits.
    private static final Duration DRAIN_WINDOW = Duration.ofSeconds(30);

    private final ComponentId id;
    private final OtlpReceiverConfig config;
    private final PayloadDispatch dispatch;
    private final GatewayMetrics telemetry;
    private final Clock clock;
    private final CountDownLatch stopped = new CountDownLatch(1);

    private @Nullable WireServer server;
    private @Nullable AdmissionControl admission;
    private @Nullable CompletionStage<Void> shutdownStage;

    /// Builds a server; it acquires network resources only on [#start()].
    ///
    /// @param id        the receiver that results are attributed to
    /// @param config    the receiver config
    /// @param dispatch  the per-signal dispatch seam
    /// @param telemetry the registry the admission instruments report to
    /// @param clock     the clock request deadlines are measured on
    public OtlpServer(ComponentId id, OtlpReceiverConfig config, PayloadDispatch dispatch,
            GatewayMetrics telemetry, Clock clock) {
        this.id = id;
        this.config = config;
        this.dispatch = dispatch;
        this.telemetry = telemetry;
        this.clock = clock;
    }

    /// Binds the port and starts serving. Idempotent until shutdown begins.
    ///
    /// @throws IOException when the port cannot be bound
    public synchronized void start() throws IOException {
        if (shutdownStage != null) {
            throw new IllegalStateException("server is already stopped");
        }
        if (server != null) {
            return;
        }
        var control = AdmissionControl.of(config, telemetry, id);
        try {
            var endpoints = ExportEndpoint.all(id, dispatch, control, clock);
            var starting = switch (config.protocol()) {
                case GRPC -> new GrpcServer(config, endpoints);
                case HTTP_PROTOBUF -> new HttpServer(config, endpoints);
            };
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
    ///
    /// @return true while the server is serving
    public synchronized boolean isStarted() {
        return server != null && shutdownStage == null;
    }

    /// The bound port, or `0` before the server has started.
    ///
    /// @return the port
    public synchronized int port() {
        return server == null ? 0 : server.port();
    }

    /// Drains the server within its own window. `timeout` bounds the returned stage only: the drain
    /// goes on after the stage has timed out.
    ///
    /// @param timeout how long the caller waits
    /// @return a stage that completes when the port and every connection are closed
    public synchronized CompletionStage<Void> shutdown(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        if (shutdownStage != null) {
            return shutdownStage;
        }
        var stopping = server;
        if (stopping == null) {
            shutdownStage = CompletableFuture.completedStage(null);
            return shutdownStage;
        }
        admission.close();
        shutdownStage = CompletableFuture.runAsync(() -> {
                    try {
                        stopping.stop(DRAIN_WINDOW);
                    } catch (InterruptedException e) {
                        throw new CompletionException(e);
                    } finally {
                        stopped.countDown();
                    }
                }, task -> Thread.ofVirtual().name("otlp-server-shutdown").start(task))
                .orTimeout(TimeUnit.NANOSECONDS.convert(timeout), TimeUnit.NANOSECONDS)
                .minimalCompletionStage();
        return shutdownStage;
    }
}
