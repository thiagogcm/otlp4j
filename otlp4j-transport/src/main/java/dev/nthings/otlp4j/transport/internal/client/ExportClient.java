package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.transport.internal.protocol.Interruption;
import java.time.Clock;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Delivers payloads to one endpoint, whichever protocol it speaks. It prepares each request on the
/// calling thread, has an [ExportDelivery] carry it over the configured [Wire], reports it, and drains
/// what is in flight at shutdown.
public final class ExportClient {

    private static final Logger log = LoggerFactory.getLogger(ExportClient.class);

    private final ComponentId id;
    private final ExporterSettings settings;
    private final Clock clock;
    private final ExporterTelemetry telemetry;
    private final RequestEncoder encoder;
    private final Set<InFlight> inFlight = ConcurrentHashMap.newKeySet();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private @Nullable Wire wire;
    private boolean closing;

    /// Builds a client; it acquires network resources only on [#start()].
    ///
    /// @param ctx the context of the exporter, to which its metrics and spans are attributed
    public ExportClient(ComponentContext ctx, ExporterSettings settings) {
        this.id = ctx.id();
        this.settings = settings;
        this.clock = ctx.clock();
        this.telemetry = new ExporterTelemetry(ctx, settings, log);
        this.encoder = new RequestEncoder(settings);
    }

    /// Creates the protocol's resources, without connecting. Idempotent until shutdown begins.
    ///
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public synchronized void start() {
        if (closing) {
            throw new IllegalStateException("exporter is already stopped");
        }
        if (wire == null) {
            log.info("exporter {} sends OTLP over {} to {}", id, settings.protocol(), settings.endpoint());
            wire = switch (settings.protocol()) {
                case GRPC -> new GrpcWire(settings);
                case HTTP -> new HttpWire(settings);
            };
        }
    }

    /// Whether the client has started and shutdown has not begun.
    public synchronized boolean isStarted() {
        return wire != null && !closing;
    }

    /// Exports one payload and waits for the outcome, within the deadline of `context` or the total timeout, whichever
    /// is shorter. Every failure is a typed result, except the use of an exporter that was never started.
    ///
    /// @param context has the client's headers, for those the settings forward, and the spans the payload comes
    ///                from
    /// @throws InterruptedException when the thread was interrupted, which abandons the export
    public DeliveryResult export(ConsumeContext context, Payload<?> payload) throws InterruptedException {
        var remaining = context.deadline().remaining(clock);
        if (!remaining.isPositive()) {
            return DeliveryResult.timedOut("the deadline of the export had passed before it began");
        }
        var budget = TimeBudget.of(
                remaining.compareTo(settings.totalTimeout()) < 0 ? remaining : settings.totalTimeout());
        var export = telemetry.begin(payload.signal(), context.origins());
        final Payload<?> encoded;
        try {
            encoded = ExportRequests.encoded(payload);
        } catch (RuntimeException e) {
            var result = unprepared(e);
            export.unprepared(payload, result);
            return result;
        }
        DeliveryResult result = null;
        try {
            result = deliver(context, encoded, export, budget);
            return result;
        } finally {
            report(export, encoded, result);
        }
    }

    /// A failing registry cannot change the outcome, which would make the caller send the payload again.
    private static void report(ExporterTelemetry.Export export, Payload<?> encoded, @Nullable DeliveryResult result) {
        try {
            export.ended(encoded, result);
        } catch (RuntimeException failure) {
            log.debug("could not report an export", failure);
        }
    }

    private DeliveryResult deliver(ConsumeContext context, Payload<?> encoded,
            ExporterTelemetry.Export export, TimeBudget budget) throws InterruptedException {
        final InFlight call;
        final Wire wire;
        synchronized (this) {
            if (closing) {
                return DeliveryResult.shuttingDown("exporter is stopping");
            }
            if (this.wire == null) {
                throw new IllegalStateException("exporter has not been started");
            }
            wire = this.wire;
            // Under the lock, so that shutdown waits for every export that was accepted.
            call = new InFlight(new Interruption(), new CountDownLatch(1));
            inFlight.add(call);
        }
        try (var _ = call.interruption()) {
            return new ExportDelivery(wire, id, settings, export::retries, budget).run(new Wire.Request(
                    encoder.encode(ExportRequests.bytes(encoded)),
                    ExportHeaders.resolve(settings, context.metadata(), export.traceHeaders()),
                    encoded.signal()));
        } catch (ExportHeaders.SupplierException e) {
            // Not the payload's fault: for example, the service that issues the token was not available.
            return DeliveryResult.fromFailure("the header supplier failed", e.getCause());
        } catch (RuntimeException e) {
            return unprepared(e);
        } catch (InterruptedException abandoned) {
            if (call.interruption().isRequested()) {
                return DeliveryResult.shuttingDown("exporter stopped before the export ended");
            }
            throw abandoned;
        } finally {
            inFlight.remove(call);
            call.ended().countDown();
        }
    }

    /// An export under way, for flush and shutdown to wait for and to interrupt.
    private record InFlight(Interruption interruption, CountDownLatch ended) {}

    /// Nothing has been sent, and the same payload would fail the same way again.
    private static DeliveryResult unprepared(RuntimeException failure) {
        return DeliveryResult.permanentFrom("failed to prepare the OTLP request", failure);
    }

    /// Waits for the exports accepted before this call to end.
    ///
    /// @throws TimeoutException when the budget ran out first; the exports go on
    public void flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        awaitEnd(List.copyOf(inFlight), budget);
    }

    private static void awaitEnd(List<InFlight> calls, TimeBudget budget)
            throws InterruptedException, TimeoutException {
        for (var call : calls) {
            if (!call.ended().await(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                var late = calls.stream().filter(other -> other.ended().getCount() > 0).count();
                throw new TimeoutException(late + " exports in flight did not settle in time");
            }
        }
    }

    /// Waits for the exports in flight and closes the connections. Exports that have not ended when the
    /// budget is spent end with a retryable `SHUTDOWN` result. A second call only waits for the first.
    ///
    /// @throws TimeoutException when exports had to be ended
    public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
        if (!beginShutdown()) {
            if (!stopped.await(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("the exporter was still shutting down at the deadline");
            }
            return;
        }
        var calls = List.copyOf(inFlight);
        try {
            awaitEnd(calls, budget);
        } finally {
            calls.forEach(call -> call.interruption().request());
            try {
                if (wire != null) {
                    wire.close(budget);
                }
            } finally {
                stopped.countDown();
            }
        }
    }

    /// Refuses further exports, so that whoever began the shutdown sees every export there will be.
    private synchronized boolean beginShutdown() {
        var first = !closing;
        closing = true;
        return first;
    }
}
