package dev.nthings.otlp4j.service.internal;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Partial;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.signal.Payload;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

/// Delivers one payload to every peer and merges their results. The peers are guarded consumers, so a peer
/// that fails answers with a rejection.
///
/// @param <T>   the signal's domain batch type
/// @param peers the downstream consumers, at least one
public record FanOutConsumer<T>(List<SignalConsumer<T>> peers) implements SignalConsumer<T> {

    /// Copies the peers.
    public FanOutConsumer {
        peers = List.copyOf(peers);
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        var deliveries = peers.stream().map(peer -> peer.consume(context, data).toCompletableFuture()).toList();
        return CompletableFuture.allOf(deliveries.toArray(CompletableFuture[]::new))
                .thenApply(_ -> merge(deliveries.stream().map(CompletableFuture::join).toList()));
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
