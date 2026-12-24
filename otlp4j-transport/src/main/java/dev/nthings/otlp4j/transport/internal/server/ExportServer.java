package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// The lifecycle of a receiver's server, whichever protocol it speaks.
public final class ExportServer {

    private static final Logger log = LoggerFactory.getLogger(ExportServer.class);

    /// How long requests in flight may take to finish once shutdown begins, however long the caller
    /// waits.
    private static final Duration DRAIN_WINDOW = Duration.ofSeconds(30);

    private final ComponentId id;
    private final ReceiverSettings settings;
    private final SignalConsumers consumers;
    private final ComponentContext ctx;
    private final CountDownLatch stopped = new CountDownLatch(1);

    private @Nullable WireServer server;
    private @Nullable AdmissionControl admission;
    private int port;
    private boolean stopping;

    /// Builds a server; it acquires network resources only on [#start()].
    ///
    /// @param ctx the context of the receiver, with the clock that request deadlines are measured on
    public ExportServer(ComponentContext ctx, ReceiverSettings settings, SignalConsumers consumers) {
        this.id = ctx.id();
        this.settings = settings;
        this.consumers = consumers;
        this.ctx = ctx;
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
        var control = new AdmissionControl(settings, ctx.metrics(), id);
        try {
            var endpoints = Signal.values().stream()
                    .<ExportEndpoint<?>>map(signal -> endpoint(signal, control))
                    .toList();
            var starting = wireServer(endpoints);
            starting.start();
            server = starting;
            port = starting.port();
        } catch (IOException | RuntimeException | Error failure) {
            control.close();
            throw failure;
        }
        admission = control;
        keepProcessRunning();
        log.info("receiver {} listens for OTLP over {} on {}, port {}",
                id, settings.protocol(), settings.bindHost(), port);
    }

    private WireServer wireServer(List<ExportEndpoint<?>> endpoints) {
        return switch (settings.protocol()) {
            case GRPC -> new GrpcServer(settings, endpoints);
            case HTTP -> new HttpServer(settings, endpoints);
        };
    }

    private <T extends SignalData> ExportEndpoint<T> endpoint(Signal<T> signal, AdmissionControl admission) {
        var consumer = consumers.signals().contains(signal) ? consumers.consumer(signal) : null;
        return new ExportEndpoint<>(
                signal, new SignalSource<>(signal, id, consumer, ctx.metrics()), admission, ctx);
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

    /// The port the server was bound to, also after shutdown, or `0` before it has started.
    public synchronized int port() {
        return port;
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
