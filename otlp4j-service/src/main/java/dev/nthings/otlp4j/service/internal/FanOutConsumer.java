package dev.nthings.otlp4j.service.internal;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Partial;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.signal.Payload;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/// Delivers one payload to every peer and merges their results. The peers are guarded consumers, so a peer
/// that fails answers with a rejection.
public final class FanOutConsumer<T> implements SignalConsumer<T> {

    private final List<SignalConsumer<T>> peers;

    /// The peers that run on the caller's thread: those that answer at once, then one that may not.
    private final List<SignalConsumer<T>> here;

    /// The other peers, which get a thread each so that a slow one does not delay the rest.
    private final List<SignalConsumer<T>> elsewhere;

    /// @param peers the downstream consumers, at least one
    public FanOutConsumer(List<SignalConsumer<T>> peers) {
        this.peers = List.copyOf(peers);
        var waiting = this.peers.stream().filter(peer -> !peer.answersAtOnce()).toList();
        elsewhere = waiting.stream().skip(1).toList();
        here = Stream.concat(
                this.peers.stream().filter(SignalConsumer::answersAtOnce), waiting.stream().limit(1)).toList();
    }

    public List<SignalConsumer<T>> peers() {
        return peers;
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException {
        var results = new ArrayList<DeliveryResult>(peers.size());
        if (elsewhere.isEmpty()) {
            for (var peer : here) {
                results.add(peer.consume(context, data));
            }
            return merge(results);
        }
        try (var threads = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("otlp4j-fan-out").factory())) {
            try {
                var deliveries = elsewhere.stream()
                        .map(peer -> threads.submit(() -> peer.consume(context, data)))
                        .toList();
                for (var peer : here) {
                    results.add(peer.consume(context, data));
                }
                for (var delivery : deliveries) {
                    results.add(delivery.get());
                }
                return merge(results);
            } catch (InterruptedException abandoned) {
                threads.shutdownNow();
                throw abandoned;
            }
        } catch (ExecutionException failure) {
            // The peers are guarded, so only a fatal error gets here.
            if (failure.getCause() instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException(failure.getCause());
        }
    }

    /// The one answer for a sender whose payload went to several peers.
    ///
    /// A rejection wins, and a permanent one over a retryable one, because sending the payload again cannot
    /// satisfy that peer. The merged rejection is that of the first peer that forced it, with the longest
    /// wait any peer asked for. Without a rejection the largest partial count is reported, because a sum
    /// would count an item once per peer.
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
            return new Rejected(decisive.disposition(), decisive.reason(), messages, decisive.cause(), retryAfter,
                    decisive.provenance());
        }
        var provenance = results.getFirst().provenance();
        var partials = only(Partial.class, results);
        if (partials.isEmpty()) {
            return DeliveryResult.accepted(provenance);
        }
        var rejectedItems = partials.stream().mapToLong(Partial::rejectedItems).max().getAsLong();
        return DeliveryResult.partial(rejectedItems, messages, provenance);
    }

    private static <R extends DeliveryResult> List<R> only(Class<R> type, List<DeliveryResult> results) {
        return results.stream().filter(type::isInstance).map(type::cast).toList();
    }
}
