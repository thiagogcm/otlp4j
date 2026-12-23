package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Delivers one request at a time to the destination and records what it did not take.
///
/// Without a [RedeliveryPolicy] a request gets one attempt. With one, a retryable rejection is retried by
/// the worker that made the attempt, which stays occupied during the wait, so that concurrency never
/// exceeds the consumer count. Any other answer ends the request, a partial success too, because the
/// accepted items would be delivered twice. The request is given up as soon as the next wait would pass
/// the policy's budget.
///
/// When the queue stops, a wait ends at once and the request gets one last attempt, or stays where it is
/// when the storage is durable.
final class RequestDelivery<T> {

    private static final Logger log = LoggerFactory.getLogger(RequestDelivery.class);

    private final SignalConsumer<T> destination;
    private final @Nullable RedeliveryPolicy redelivery;
    private final Provenance provenance;
    private final QueueLosses losses;
    private final StopSignal stop;
    private final boolean durable;
    private final BooleanSupplier storageClosed;

    /// @param durable       whether the storage keeps a request that is not delivered for the next start
    /// @param storageClosed whether the storage can no longer record that a request is finished
    RequestDelivery(
            SignalConsumer<T> destination,
            @Nullable RedeliveryPolicy redelivery,
            Provenance provenance,
            QueueLosses losses,
            StopSignal stop,
            boolean durable,
            BooleanSupplier storageClosed) {
        this.destination = destination;
        this.redelivery = redelivery;
        this.provenance = provenance;
        this.losses = losses;
        this.stop = stop;
        this.durable = durable;
        this.storageClosed = storageClosed;
    }

    /// @return whether the queue is finished with the request, rather than leaving it to the next start
    boolean deliver(Payload<T> request, ConsumeContext context) {
        var startedAt = System.nanoTime();
        for (var attempts = 1; ; attempts++) {
            var result = attempt(request, context);
            // Read once, so that one attempt gets one answer. A stop that begins after this ends the wait
            // below, where the request is kept or gets its last attempt.
            var stopping = stop.isRaised();
            if (!(result instanceof Rejected rejected && rejected.isRetryable())) {
                // What the storage cannot record any more is delivered again, so a rejection is no loss yet.
                return !(stopping && durable && storageClosed.getAsBoolean()) && finished(request, result, null);
            }
            if (stopping && durable) {
                return false;
            }
            if (redelivery == null) {
                return finished(request, result, null);
            }
            if (stopping) {
                return finished(request, result, "redelivery stopped by shutdown after " + attempts + " attempts");
            }
            var wait = waitAfter(attempts, redelivery.backoff(), rejected.retryAfter());
            if (wait.compareTo(redelivery.maxElapsed().minusNanos(System.nanoTime() - startedAt)) > 0) {
                return finished(request, result, "redelivery budget of " + redelivery.maxElapsed()
                        + " exhausted after " + attempts + " attempts, the next wait of " + wait + " would pass it");
            }
            log.debug("exporter {} ({}) redelivers a request in {} ms, after attempt {}: {}",
                    provenance.componentId(), provenance.signal(), wait.toMillis(), attempts, rejected.message());
            try {
                if (stop.await(wait) && durable) {
                    return false;
                }
            } catch (InterruptedException e) {
                // Only a stop that ran out of time interrupts a worker.
                Thread.currentThread().interrupt();
                return !durable
                        && finished(request, result, "redelivery interrupted after " + attempts + " attempts");
            }
        }
    }

    private boolean finished(Payload<T> request, DeliveryResult result, @Nullable String gaveUp) {
        losses.settled(request.itemCount(), result, gaveUp);
        return true;
    }

    /// The larger of the backoff and the time the destination asked for.
    private static Duration waitAfter(int attempts, BackoffPolicy backoff, @Nullable Duration retryAfter) {
        var wait = backoff.delay(attempts);
        return retryAfter != null && retryAfter.compareTo(wait) > 0 ? retryAfter : wait;
    }

    private DeliveryResult attempt(Payload<T> request, ConsumeContext context) {
        try {
            var result = destination.consume(context, request).toCompletableFuture().join();
            return result != null
                    ? result
                    : DeliveryResult.permanent("downstream returned a null delivery result", provenance);
        } catch (Throwable failure) {
            // Rethrows a fatal error, which ends this worker and the queue with it.
            return DeliveryResult.fromFailure("delivery queue drain", failure, provenance);
        }
    }
}
