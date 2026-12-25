package dev.nthings.otlp4j.core.result;

import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/// The outcome of feeding one telemetry payload to a consumer, as OTLP distinguishes them: full success,
/// partial success, or rejection of the whole payload.
public sealed interface DeliveryResult {

    /// Every item was accepted.
    record Accepted() implements DeliveryResult {
        private static final Accepted INSTANCE = new Accepted();
    }

    /// Some items were rejected, and sending them again cannot help. No rejected items means that all were
    /// accepted and the message is a warning.
    ///
    /// @param rejectedItems the number of rejected items
    record Partial(long rejectedItems, String message) implements DeliveryResult {

        /// Rejects nulls and values that contradict each other.
        public Partial {
            if (rejectedItems < 0) {
                throw new IllegalArgumentException("rejectedItems must be non-negative, got " + rejectedItems);
            }
            Objects.requireNonNull(message, "message");
        }
    }

    /// The whole payload was rejected.
    ///
    /// @param disposition whether the sender may send it again
    /// @param reason      the kind of failure
    /// @param cause       the failure behind the rejection, or null for none
    /// @param retryAfter  how long the sender should wait, or null for no hint; only on a retryable rejection
    record Rejected(
            Disposition disposition,
            DeliveryReason reason,
            String message,
            @Nullable Throwable cause,
            @Nullable Duration retryAfter) implements DeliveryResult {

        /// Rejects nulls and values that contradict each other.
        public Rejected {
            Objects.requireNonNull(disposition, "disposition");
            Objects.requireNonNull(reason, "reason");
            Objects.requireNonNull(message, "message");
            if (retryAfter != null && disposition != Disposition.RETRYABLE) {
                throw new IllegalArgumentException("retryAfter is only valid on a retryable rejection");
            }
            if (retryAfter != null && !retryAfter.isPositive()) {
                throw new IllegalArgumentException("retryAfter must be > 0, got " + retryAfter);
            }
        }

        /// Whether the sender may send the payload again.
        public boolean isRetryable() {
            return disposition == Disposition.RETRYABLE;
        }
    }

    /// A full success.
    static DeliveryResult accepted() {
        return Accepted.INSTANCE;
    }

    /// A partial success.
    ///
    /// @param rejectedItems the number of rejected items
    static DeliveryResult partial(long rejectedItems, String message) {
        return new Partial(rejectedItems, message);
    }

    /// A rejection the sender may retry, for a failure of the producing component.
    static Rejected retryable(String message) {
        return retryable(message, null);
    }

    /// A rejection the sender may retry, for a failure of the producing component.
    ///
    /// @param cause      the failure behind it, or null
    static Rejected retryable(String message, @Nullable Throwable cause) {
        return new Rejected(Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, message, cause, null);
    }

    /// A rejection the sender may retry after `retryAfter`, because the producing component is overloaded.
    ///
    /// @param retryAfter how long the sender should wait
    static Rejected throttled(Duration retryAfter, String message) {
        return new Rejected(
                Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, message, null, retryAfter);
    }

    /// A retryable rejection because the operation ran out of time.
    static Rejected timedOut(String message) {
        return new Rejected(Disposition.RETRYABLE, DeliveryReason.TIMEOUT, message, null, null);
    }

    /// A retryable rejection because the producing component is shutting down.
    static Rejected shuttingDown(String message) {
        return new Rejected(Disposition.RETRYABLE, DeliveryReason.SHUTDOWN, message, null, null);
    }

    /// A rejection the sender must not retry, for a failure of the producing component.
    static Rejected permanent(String message) {
        return permanent(message, null);
    }

    /// A rejection the sender must not retry, for a failure of the producing component.
    ///
    /// @param cause      the failure behind it, or null
    static Rejected permanent(String message, @Nullable Throwable cause) {
        return new Rejected(Disposition.PERMANENT, DeliveryReason.LOCAL_FAILURE, message, cause, null);
    }

    /// A rejection the sender must not retry, because the payload is larger than the producing component takes at once.
    /// The sender may send it in smaller parts.
    static Rejected tooLarge(String message) {
        return new Rejected(Disposition.PERMANENT, DeliveryReason.TOO_LARGE, message, null, null);
    }

    /// Turns a failure into a rejection. It is retryable unless the payload could not be decoded: a failure
    /// that nobody classified is more likely a passing fault, and calling it permanent would make senders
    /// drop data they could have delivered. The OpenTelemetry Collector decides the same way.
    ///
    /// A [CompletionException] is unwrapped, an [Error] is rethrown, and an [InterruptedException] restores
    /// the thread's interrupt flag.
    ///
    /// @param prefix     names the step that failed
    static Rejected fromFailure(String prefix, Throwable failure) {
        var cause = unwrap(failure);
        if (cause instanceof UndecodablePayloadException) {
            return permanentFrom(prefix, cause);
        }
        var reason = cause instanceof TimeoutException ? DeliveryReason.TIMEOUT : DeliveryReason.LOCAL_FAILURE;
        return new Rejected(Disposition.RETRYABLE, reason, prefix + ": " + cause, cause, null);
    }

    /// Turns a failure into a permanent rejection, for a caller that knows that another attempt would fail
    /// the same way. It treats the failure as [#fromFailure] does.
    ///
    /// @param prefix     names the step that failed
    static Rejected permanentFrom(String prefix, Throwable failure) {
        var cause = unwrap(failure);
        var reason = cause instanceof UndecodablePayloadException
                ? DeliveryReason.PROTOCOL_TRANSLATION
                : DeliveryReason.LOCAL_FAILURE;
        return new Rejected(Disposition.PERMANENT, reason, prefix + ": " + cause, cause, null);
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
