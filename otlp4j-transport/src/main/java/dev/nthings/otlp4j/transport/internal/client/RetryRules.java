package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcPushback;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/// Decides from one failed attempt whether another can help and how long to wait for it, by the retry rules of
/// the OTLP specification. The same decision classifies the failure for the caller once no attempt is left.
final class RetryRules {

    /// `RESOURCE_EXHAUSTED` also needs a `google.rpc.RetryInfo`: without one, the client cannot
    /// tell an overloaded server from a request that is too large.
    private static final Set<Status.Code> RETRYABLE_GRPC = Set.of(
            Status.Code.CANCELLED, Status.Code.DEADLINE_EXCEEDED, Status.Code.RESOURCE_EXHAUSTED,
            Status.Code.ABORTED, Status.Code.OUT_OF_RANGE, Status.Code.UNAVAILABLE, Status.Code.DATA_LOSS);

    private static final Set<Integer> RETRYABLE_HTTP = Set.of(408, 429, 502, 503, 504);

    /// A server can ask for a wait of any length, and one of centuries does not fit where it is counted in nanoseconds.
    private static final Duration LONGEST_WAIT = Duration.ofDays(365);

    private RetryRules() {}

    /// @param serverWait the wait the server asked for, cut to a year, or null to use the policy's backoff
    record Decision(boolean retryable, @Nullable Duration serverWait) {

        Decision {
            if (serverWait != null && serverWait.compareTo(LONGEST_WAIT) > 0) {
                serverWait = LONGEST_WAIT;
            }
        }

        static final Decision PERMANENT = new Decision(false, null);

        static final Decision RETRY = new Decision(true, null);

        /// The wait before the attempt that follows attempt number `attempt`.
        Duration waitAfter(int attempt, BackoffPolicy backoff) {
            return serverWait != null ? serverWait : backoff.delay(attempt);
        }

        /// The result of an export whose last attempt failed this way.
        DeliveryResult toResult(String message, @Nullable Throwable cause) {
            return new DeliveryResult.Rejected(
                    retryable ? Disposition.RETRYABLE : Disposition.PERMANENT,
                    DeliveryReason.DOWNSTREAM, message, cause, serverWait);
        }
    }

    /// Decides for a gRPC call that failed, which is also how grpc-java reports a failed connection. A negative
    /// pushback always stops the retries. Among positive hints, `RetryInfo` wins over the pushback.
    ///
    /// @param respectHints whether the policy honours the waits a server asks for
    static Decision grpc(Status status, Metadata trailers, boolean respectHints) {
        var pushback = GrpcPushback.pushbackMillis(trailers);
        if (pushback != null && pushback < 0 || !RETRYABLE_GRPC.contains(status.getCode())) {
            return Decision.PERMANENT;
        }
        var retryDelay = GrpcPushback.retryDelay(trailers);
        if (retryDelay == null && status.getCode() == Status.Code.RESOURCE_EXHAUSTED) {
            return Decision.PERMANENT;
        }
        if (!respectHints) {
            return Decision.RETRY;
        }
        if (retryDelay == null && pushback != null && pushback > 0) {
            retryDelay = Duration.ofMillis(pushback);
        }
        return new Decision(true, retryDelay);
    }

    /// Decides for an HTTP response other than `2xx`.
    ///
    /// @param retryAfter   the `Retry-After` header, or null without one
    /// @param respectHints whether the policy honours the waits a server asks for
    static Decision http(int code, @Nullable String retryAfter, boolean respectHints) {
        if (!RETRYABLE_HTTP.contains(code)) {
            return Decision.PERMANENT;
        }
        return respectHints && retryAfter != null
                ? new Decision(true, parseRetryAfter(retryAfter.strip()))
                : Decision.RETRY;
    }

    /// The positive wait a `Retry-After` value asks for, as seconds or as an HTTP date, or null when it
    /// asks for none or cannot be read.
    private static @Nullable Duration parseRetryAfter(String value) {
        Duration wait;
        try {
            wait = Duration.ofSeconds(Long.parseLong(value));
        } catch (NumberFormatException notSeconds) {
            try {
                var until = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                wait = Duration.between(Instant.now(), until);
            } catch (DateTimeParseException neither) {
                return null;
            }
        }
        return wait.isPositive() ? wait : null;
    }
}
