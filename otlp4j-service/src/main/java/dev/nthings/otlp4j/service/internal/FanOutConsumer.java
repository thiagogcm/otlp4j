package dev.nthings.otlp4j.service.internal;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Partial;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/// Delivers one payload to every peer and merges their results.
public final class FanOutConsumer<T extends SignalData> implements Downstream<T> {

    private final List<Downstream<T>> peers;

    /// The peers that run on the caller's thread: those that answer at once, then one that may not.
    private final List<Downstream<T>> here;

    /// The other peers, which get a thread each so that a slow one does not delay the rest.
    private final List<Downstream<T>> elsewhere;

    private final boolean answersAtOnce;

    /// @param peers the downstream consumers, at least one
    public FanOutConsumer(List<Downstream<T>> peers) {
        this.peers = List.copyOf(peers);
        var waiting = this.peers.stream().filter(peer -> !peer.answersAtOnce()).toList();
        answersAtOnce = waiting.isEmpty();
        elsewhere = waiting.stream().skip(1).toList();
        here = Stream.concat(
                this.peers.stream().filter(Downstream::answersAtOnce), waiting.stream().limit(1)).toList();
    }

    public List<Downstream<T>> peers() {
        return peers;
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException {
        if (elsewhere.isEmpty()) {
            var results = new Results();
            for (var peer : here) {
                results.add(peer.consume(context, data));
            }
            return results.merged();
        }
        var deliveries = new ArrayList<FutureTask<DeliveryResult>>(elsewhere.size());
        for (var peer : elsewhere) {
            var delivery = new FutureTask<>(() -> peer.consume(context, data));
            Thread.ofVirtual().name("otlp4j-fan-out").start(delivery);
            deliveries.add(delivery);
        }
        try {
            var results = new Results();
            for (var peer : here) {
                results.add(peer.consume(context, data));
            }
            for (var delivery : deliveries) {
                results.add(delivery.get());
            }
            return results.merged();
        } catch (ExecutionException failure) {
            // A peer answers with a result, so only a fatal error gets here.
            if (failure.getCause() instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException(failure.getCause());
        } finally {
            // Interrupts the deliveries that have not ended, which are left when this thread is interrupted.
            deliveries.forEach(delivery -> delivery.cancel(true));
        }
    }

    @Override
    public boolean answersAtOnce() {
        return answersAtOnce;
    }

    /// What the peers answered. Usually all of them accept, which takes no list.
    private static final class Results {

        private boolean accepted;
        private @Nullable List<DeliveryResult> others;

        void add(DeliveryResult result) {
            if (result instanceof DeliveryResult.Accepted) {
                accepted = true;
                return;
            }
            if (others == null) {
                others = new ArrayList<>();
            }
            others.add(result);
        }

        DeliveryResult merged() {
            if (others == null) {
                return DeliveryResult.accepted();
            }
            if (accepted) {
                // How many accepted makes no difference.
                others.add(DeliveryResult.accepted());
            }
            return merge(others);
        }
    }

    /// The one answer for a sender whose payload went to several peers.
    ///
    /// A rejection wins, and a permanent one over a retryable one, because sending the payload again cannot
    /// satisfy that peer. The merged rejection is that of the first peer that forced it, with the longest
    /// wait any peer asked for. Without a rejection the largest partial count is reported, because a sum
    /// would count an item once per peer.
    ///
    /// Too large is the answer only when no peer accepted anything, because it invites the sender to send the payload
    /// again in parts.
    static DeliveryResult merge(List<DeliveryResult> results) {
        var messages = results.stream()
                .map(result -> switch (result) {
                    case Rejected rejected -> rejected.message();
                    case Partial partial -> partial.message();
                    case DeliveryResult.Accepted _ -> "";
                })
                .filter(message -> !message.isEmpty())
                .collect(Collectors.joining("; "));

        var rejections = only(Rejected.class, results);
        if (!rejections.isEmpty()) {
            var permanent = rejections.stream().filter(rejection -> !rejection.isRetryable()).findFirst();
            var decisive = permanent.orElseGet(rejections::getFirst);
            var retryAfter = permanent.isPresent() ? null : rejections.stream()
                    .map(Rejected::retryAfter)
                    .filter(Objects::nonNull)
                    .max(Comparator.<Duration>naturalOrder())
                    .orElse(null);
            var reason = decisive.reason() == DeliveryReason.TOO_LARGE && rejections.size() < results.size()
                    ? DeliveryReason.LOCAL_FAILURE
                    : decisive.reason();
            return new Rejected(decisive.disposition(), reason, messages, decisive.cause(), retryAfter);
        }
        var partials = only(Partial.class, results);
        if (partials.isEmpty()) {
            return DeliveryResult.accepted();
        }
        var rejectedItems = partials.stream().mapToLong(Partial::rejectedItems).max().getAsLong();
        return DeliveryResult.partial(rejectedItems, messages);
    }

    private static <R extends DeliveryResult> List<R> only(Class<R> type, List<DeliveryResult> results) {
        return results.stream().filter(type::isInstance).map(type::cast).toList();
    }
}
