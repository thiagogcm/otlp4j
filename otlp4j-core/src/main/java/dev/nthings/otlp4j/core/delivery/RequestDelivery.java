package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.delivery.storage.QueueId;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Makes one attempt at a time to deliver a request and records what the destination did not take.
///
/// Without a [RedeliveryPolicy] a request gets one attempt. With one, a retryable rejection calls for
/// [another][Outcome.Again]. Any other answer ends the request, a partial success too, because the accepted
/// items would be delivered twice. The request is given up as soon as the next wait would pass the policy's
/// budget. An [Error] counts as a retryable rejection, so that running out of memory once costs an attempt and
/// not the queue.
///
/// Once the queue stops, a request gets no further attempt after a failure, and stays where it is when the
/// storage is durable.
final class RequestDelivery<T extends SignalData> {

    private static final Logger log = LoggerFactory.getLogger(RequestDelivery.class);

    /// What an attempt means for its request.
    sealed interface Outcome {

        /// The queue is finished with it, delivered or not.
        record Settled() implements Outcome {
            private static final Settled INSTANCE = new Settled();
        }

        /// The storage keeps it for the next start.
        record Kept() implements Outcome {
            private static final Kept INSTANCE = new Kept();
        }

        /// It is to be attempted again after `delay`.
        record Again(Batch.Attempts attempts, Duration delay) implements Outcome {}
    }

    private final SignalConsumer<T> destination;
    private final @Nullable RedeliveryPolicy redelivery;
    private final QueueId id;
    private final QueueLosses losses;
    private final StopSignal stop;
    private final boolean durable;
    private final BooleanSupplier storageClosed;

    /// @param durable       whether the storage keeps a request that is not delivered for the next start
    /// @param storageClosed whether the storage can no longer record that a request is finished
    RequestDelivery(
            SignalConsumer<T> destination,
            @Nullable RedeliveryPolicy redelivery,
            QueueId id,
            QueueLosses losses,
            StopSignal stop,
            boolean durable,
            BooleanSupplier storageClosed) {
        this.destination = destination;
        this.redelivery = redelivery;
        this.id = id;
        this.losses = losses;
        this.stop = stop;
        this.durable = durable;
        this.storageClosed = storageClosed;
    }

    /// @param earlier the attempts made at the request before this one
    Outcome deliver(Payload<T> request, ConsumeContext context, Batch.Attempts earlier) {
        var result = attempt(request, context);
        if (result instanceof DeliveryResult.Accepted) {
            // What the storage cannot record any more is delivered again.
            return storageClosed.getAsBoolean() ? Outcome.Kept.INSTANCE : Outcome.Settled.INSTANCE;
        }
        return conclude(request.itemCount(), result, earlier);
    }

    /// What follows from a failure that is not the destination's.
    ///
    /// @param items   the items of the request
    /// @param earlier the attempts made at the request before this one
    Outcome failed(long items, Throwable failure, Batch.Attempts earlier) {
        return conclude(items, rejection(failure), earlier);
    }

    private Outcome conclude(long items, DeliveryResult result, Batch.Attempts earlier) {
        var attempts = new Batch.Attempts(earlier.made() + 1, earlier.startedAt());
        // Read once, so that one attempt gets one answer. A stop that begins after this ends the wait, after
        // which the request is kept or gets its last attempt.
        var stopping = stop.isRaised();
        if (!(result instanceof Rejected rejected && rejected.isRetryable())) {
            // What the storage cannot record any more is delivered again, so a rejection is no loss yet.
            return storageClosed.getAsBoolean() ? Outcome.Kept.INSTANCE : settled(items, result, null);
        }
        if (stopping && durable) {
            return Outcome.Kept.INSTANCE;
        }
        if (redelivery == null) {
            return settled(items, result, null);
        }
        if (stopping) {
            return settled(items, result, "redelivery stopped by shutdown after " + attempts.made() + " attempts");
        }
        var wait = waitAfter(attempts.made(), redelivery.backoff(), rejected.retryAfter());
        if (wait.compareTo(redelivery.maxElapsed().minusNanos(System.nanoTime() - attempts.startedAt())) > 0) {
            return settled(items, result, "redelivery budget of " + redelivery.maxElapsed() + " exhausted after "
                    + attempts.made() + " attempts, the next wait of " + wait + " would pass it");
        }
        log.debug("exporter {} ({}) redelivers a request in {}, after attempt {}: {}",
                id.exporter(), id.signal(), wait, attempts.made(), rejected.message());
        return new Outcome.Again(attempts, wait);
    }

    private Outcome settled(long items, DeliveryResult result, @Nullable String gaveUp) {
        losses.settled(items, result, gaveUp);
        return Outcome.Settled.INSTANCE;
    }

    /// The larger of the backoff and the time the destination asked for.
    private static Duration waitAfter(int attempts, BackoffPolicy backoff, @Nullable Duration retryAfter) {
        var wait = backoff.delay(attempts);
        return retryAfter != null && retryAfter.compareTo(wait) > 0 ? retryAfter : wait;
    }

    private DeliveryResult attempt(Payload<T> request, ConsumeContext context) {
        try {
            return answer(request, context);
        } catch (Error failure) {
            return rejection(failure);
        } finally {
            // One that the destination caused itself must not end the worker, which would lose what waits.
            if (Thread.interrupted() && stop.isInterrupting()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private DeliveryResult answer(Payload<T> request, ConsumeContext context) {
        try {
            var result = destination.consume(context, request);
            return result != null
                    ? result
                    : DeliveryResult.permanent("downstream returned a null delivery result");
        } catch (Throwable failure) {
            return DeliveryResult.fromFailure("delivery queue drain", failure);
        }
    }

    private Rejected rejection(Throwable failure) {
        log.error("exporter {} ({}) ran into an error while it delivered a request",
                id.exporter(), id.signal(), failure);
        return DeliveryResult.retryable("delivery queue drain: " + failure, failure);
    }
}
