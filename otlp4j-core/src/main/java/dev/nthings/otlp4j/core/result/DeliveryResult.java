package dev.nthings.otlp4j.core.result;

import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/// The outcome of feeding one telemetry payload to a consumer, as OTLP distinguishes them: full success,
/// partial success, or rejection of the whole payload.
public sealed interface DeliveryResult {

    /// The component that produced this result, and the signal it is for.
    ///
    /// @return the provenance
    Provenance provenance();

    /// Every item was accepted.
    ///
    /// @param provenance the producing component
    record Accepted(Provenance provenance) implements DeliveryResult {

        /// Validates the components.
        public Accepted {
            Objects.requireNonNull(provenance, "provenance");
        }
    }

    /// Some items were rejected, and sending them again cannot help. No rejected items means that all were
    /// accepted and the message is a warning.
    ///
    /// @param rejectedItems the number of rejected items
    /// @param message       the explanation
    /// @param provenance    the producing component
    record Partial(long rejectedItems, String message, Provenance provenance) implements DeliveryResult {

        /// Validates the components.
        public Partial {
            if (rejectedItems < 0) {
                throw new IllegalArgumentException("rejectedItems must be non-negative, got " + rejectedItems);
            }
            Objects.requireNonNull(message, "message");
            Objects.requireNonNull(provenance, "provenance");
        }
    }

    /// The whole payload was rejected.
    ///
    /// @param disposition whether the sender may send it again
    /// @param reason      the kind of failure
    /// @param message     the explanation
    /// @param cause       the failure behind the rejection, or null for none
    /// @param retryAfter  how long the sender should wait, or null for no hint; only on a retryable rejection
    /// @param provenance  the producing component
    record Rejected(
            Disposition disposition,
            DeliveryReason reason,
            String message,
            @Nullable Throwable cause,
            @Nullable Duration retryAfter,
            Provenance provenance) implements DeliveryResult {

        /// Validates the components.
        public Rejected {
            Objects.requireNonNull(disposition, "disposition");
            Objects.requireNonNull(reason, "reason");
            Objects.requireNonNull(message, "message");
            Objects.requireNonNull(provenance, "provenance");
            if (retryAfter != null && disposition != Disposition.RETRYABLE) {
                throw new IllegalArgumentException("retryAfter is only valid on a retryable rejection");
            }
            if (retryAfter != null && !retryAfter.isPositive()) {
                throw new IllegalArgumentException("retryAfter must be > 0, got " + retryAfter);
            }
        }

        /// Whether the sender may send the payload again.
        ///
        /// @return true when the disposition is retryable
        public boolean isRetryable() {
            return disposition == Disposition.RETRYABLE;
        }
    }

    /// A full success.
    ///
    /// @param provenance the producing component
    /// @return the result
    static DeliveryResult accepted(Provenance provenance) {
        return new Accepted(provenance);
    }

    /// A completed stage carrying an [#accepted(Provenance)] result.
    ///
    /// @param provenance the producing component
    /// @return the completed stage
    static CompletionStage<DeliveryResult> acceptedStage(Provenance provenance) {
        return CompletableFuture.completedFuture(accepted(provenance));
    }

    /// A partial success.
    ///
    /// @param rejectedItems the number of rejected items
    /// @param message       the explanation
    /// @param provenance    the producing component
    /// @return the result
    static DeliveryResult partial(long rejectedItems, String message, Provenance provenance) {
        return new Partial(rejectedItems, message, provenance);
    }

    /// A rejection the sender may retry, for a failure of the producing component.
    ///
    /// @param message    the explanation
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected retryable(String message, Provenance provenance) {
        return retryable(message, null, provenance);
    }

    /// A rejection the sender may retry, for a failure of the producing component.
    ///
    /// @param message    the explanation
    /// @param cause      the failure behind it, or null
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected retryable(String message, @Nullable Throwable cause, Provenance provenance) {
        return new Rejected(Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, message, cause, null, provenance);
    }

    /// A rejection the sender may retry after `retryAfter`, because the producing component is overloaded.
    ///
    /// @param retryAfter how long the sender should wait
    /// @param message    the explanation
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected throttled(Duration retryAfter, String message, Provenance provenance) {
        return new Rejected(
                Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, message, null, retryAfter, provenance);
    }

    /// A retryable rejection because the operation ran out of time.
    ///
    /// @param message    the explanation
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected timedOut(String message, Provenance provenance) {
        return new Rejected(Disposition.RETRYABLE, DeliveryReason.TIMEOUT, message, null, null, provenance);
    }

    /// A retryable rejection because the producing component is shutting down.
    ///
    /// @param message    the explanation
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected shuttingDown(String message, Provenance provenance) {
        return new Rejected(Disposition.RETRYABLE, DeliveryReason.SHUTDOWN, message, null, null, provenance);
    }

    /// A rejection the sender must not retry, for a failure of the producing component.
    ///
    /// @param message    the explanation
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected permanent(String message, Provenance provenance) {
        return permanent(message, null, provenance);
    }

    /// A rejection the sender must not retry, for a failure of the producing component.
    ///
    /// @param message    the explanation
    /// @param cause      the failure behind it, or null
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected permanent(String message, @Nullable Throwable cause, Provenance provenance) {
        return new Rejected(Disposition.PERMANENT, DeliveryReason.LOCAL_FAILURE, message, cause, null, provenance);
    }

    /// Turns a failure into a rejection. It is retryable unless the payload could not be decoded: a failure
    /// that nobody classified is more likely a passing fault, and calling it permanent would make senders
    /// drop data they could have delivered. The OpenTelemetry Collector decides the same way.
    ///
    /// A [CompletionException] is unwrapped, an [Error] is rethrown, and an [InterruptedException] restores
    /// the thread's interrupt flag.
    ///
    /// @param prefix     names the step that failed
    /// @param failure    the failure
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected fromFailure(String prefix, Throwable failure, Provenance provenance) {
        var cause = unwrap(failure);
        if (cause instanceof UndecodablePayloadException) {
            return permanentFrom(prefix, cause, provenance);
        }
        var reason = cause instanceof TimeoutException ? DeliveryReason.TIMEOUT : DeliveryReason.LOCAL_FAILURE;
        return new Rejected(Disposition.RETRYABLE, reason, prefix + ": " + cause, cause, null, provenance);
    }

    /// Turns a failure into a permanent rejection, for a caller that knows that another attempt would fail
    /// the same way. It treats the failure as [#fromFailure] does.
    ///
    /// @param prefix     names the step that failed
    /// @param failure    the failure
    /// @param provenance the producing component
    /// @return the rejection
    static Rejected permanentFrom(String prefix, Throwable failure, Provenance provenance) {
        var cause = unwrap(failure);
        var reason = cause instanceof UndecodablePayloadException
                ? DeliveryReason.PROTOCOL_TRANSLATION
                : DeliveryReason.LOCAL_FAILURE;
        return new Rejected(Disposition.PERMANENT, reason, prefix + ": " + cause, cause, null, provenance);
    }

    private static Throwable unwrap(Throwable failure) {
        var cause = failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause()
                : failure;
        if (cause instanceof Error error) {
            throw error;
        }
        if (cause instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        return cause;
    }
}
