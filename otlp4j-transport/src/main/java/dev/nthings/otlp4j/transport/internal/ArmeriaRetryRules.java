package dev.nthings.otlp4j.transport.internal;

import com.linecorp.armeria.client.ClientRequestContext;
import com.linecorp.armeria.client.HttpClient;
import com.linecorp.armeria.client.retry.Backoff;
import com.linecorp.armeria.client.retry.RetryConfig;
import com.linecorp.armeria.client.retry.RetryDecision;
import com.linecorp.armeria.client.retry.RetryRule;
import com.linecorp.armeria.client.retry.RetryingClient;
import com.linecorp.armeria.common.HttpHeaders;
import com.linecorp.armeria.common.ResponseHeaders;
import com.linecorp.armeria.common.logging.RequestLog;
import com.linecorp.armeria.common.logging.RequestLogProperty;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/// The single translation of the neutral [RetryPolicy] / [BackoffPolicy] and per-attempt / total
/// deadlines onto Armeria's retrying client, serving both OTLP protocols from one runtime. It produces
/// the [RetryingClient] decorator each protocol's client installs, so retry, backoff, and the server
/// throttling hints are delegated to Armeria rather than a hand-rolled loop.
///
/// The backoff mirrors the neutral [BackoffPolicy]: an exponential schedule with the policy's initial
/// delay, growth multiplier, jitter, and cap. The attempt cap and per-attempt deadline are set on the
/// retry config; the total deadline is the client-level response timeout the caller sets separately.
///
/// The retry decision folds the server throttling hints in a fixed precedence, evaluated per attempt
/// against the response headers and trailers:
///
/// 1. A negative gRPC `grpc-retry-pushback-ms` trailer is a stop-retry directive and wins outright over
///    every other signal: the delivery ends at a single attempt. This holds even when the policy
///    disables respecting server hints, preserving the explicit stop directive.
/// 2. Otherwise, when the response is retryable and the policy respects server hints, a
///    `RetryInfo` in the `grpc-status-details-bin` trailer wins over a positive `grpc-retry-pushback-ms`
///    trailer, which in turn wins over the policy's own exponential backoff.
/// 3. On OTLP/HTTP a retryable response's `Retry-After` header is parsed in the HTTP rule, in both the
///    numeric delta-seconds form and the RFC 1123 absolute-date form, and folded as the next backoff
///    when the policy respects server hints; it is ignored when it does not. Armeria's own
///    `useRetryAfter` is not used, because it honours only the delta-seconds form and misses the
///    absolute-date form the OTLP/HTTP spec also allows. gRPC carries no `Retry-After` header, so that
///    path only reaches the trailer hints above.
///
/// The same decision functions classify an outcome that survives the retries: the exporter turns a
/// final response or failure into a retryable or permanent downstream [DeliveryResult] through
/// [#decideHttp(int, String, boolean)], [#decideGrpc(Status, Metadata, boolean)] and
/// [#toDelivery], so the code sets and hint precedence live in exactly one place and a gateway's
/// upstream sender is told the same thing the retry loop concluded.
///
/// **Internal.** Part of the transport layer.
final class ArmeriaRetryRules {

    /// The `grpc-status` trailer (or trailers-only header) carrying the numeric gRPC status code.
    static final String GRPC_STATUS = "grpc-status";

    /// The `grpc-retry-pushback-ms` trailer: a server backoff hint in milliseconds; negative means stop.
    static final String PUSHBACK_MS = "grpc-retry-pushback-ms";

    /// The `grpc-status-details-bin` trailer: a base64 `com.google.rpc.Status` that may carry `RetryInfo`.
    static final String STATUS_DETAILS_BIN = "grpc-status-details-bin";

    /// The OTLP/HTTP `Retry-After` response header; case-insensitive on lookup.
    static final String RETRY_AFTER = "retry-after";

    /// gRPC status codes the client retries: `CANCELLED`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`,
    /// `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE`, `DATA_LOSS`. `RESOURCE_EXHAUSTED` is retryable only
    /// when the response carries a valid positive `RetryInfo` delay.
    private static final Set<Integer> RETRYABLE_GRPC = Set.of(1, 4, 8, 10, 11, 14, 15);

    /// HTTP statuses the client retries: 429, 502, 503, and 504. Request timeout (408) is permanent
    /// because it does not establish that retrying the request is safe.
    private static final Set<Integer> RETRYABLE_HTTP = Set.of(429, 502, 503, 504);

    private static final Metadata.Key<String> PUSHBACK_KEY =
            Metadata.Key.of(PUSHBACK_MS, Metadata.ASCII_STRING_MARSHALLER);

    private static final Metadata.Key<byte[]> STATUS_DETAILS_KEY =
            Metadata.Key.of(STATUS_DETAILS_BIN, Metadata.BINARY_BYTE_MARSHALLER);

    private ArmeriaRetryRules() {}

    /// Builds the [Backoff] equivalent of the neutral [BackoffPolicy]: an exponential schedule from the
    /// policy's initial delay to its cap, growing by its multiplier, perturbed by its jitter fraction. A
    /// multiplier of exactly `1.0` is a constant schedule (Armeria's exponential requires a multiplier
    /// strictly greater than one), so it maps to a fixed backoff at the initial delay.
    ///
    /// @param policy the neutral backoff policy
    /// @return the equivalent Armeria backoff
    static Backoff backoff(BackoffPolicy policy) {
        var base = Math.max(1, policy.initial().toMillis());
        var max = Math.max(base, policy.max().toMillis());
        var backoff = policy.multiplier() > 1.0
                ? Backoff.exponential(base, max, policy.multiplier())
                : Backoff.fixed(base);
        return backoff.withJitter(policy.jitter());
    }

    /// Builds the [RetryingClient] decorator for `protocol` from the neutral retry policy and the
    /// per-attempt deadline. The attempt cap and per-attempt response timeout live on the retry config;
    /// the total deadline is the client-level response timeout set by the caller. The HTTP `Retry-After`
    /// header is parsed and folded inside the HTTP rule (both the numeric and the RFC 1123 date forms),
    /// so Armeria's own `useRetryAfter` is left off; gRPC folds its trailer hints in the gRPC rule.
    ///
    /// @param protocol   the wire protocol the client speaks
    /// @param policy     the neutral retry policy
    /// @param perAttempt the per-attempt deadline
    /// @return the retrying-client decorator to install on the protocol client
    static Function<? super HttpClient, RetryingClient> decorator(
            OtlpProtocol protocol, RetryPolicy policy, Duration perAttempt) {
        var backoff = backoff(policy.backoff());
        var respectHints = policy.respectServerRetryAfter();
        RetryRule rule = switch (protocol) {
            case GRPC -> new GrpcRetryRule(backoff, respectHints);
            case HTTP_PROTOBUF -> new HttpRetryRule(backoff, respectHints);
        };
        var config = RetryConfig.builder(rule)
                .maxTotalAttempts(policy.maxAttempts())
                .responseTimeoutMillisForEachAttempt(Math.max(0, perAttempt.toMillis()))
                .build();
        return RetryingClient.builder(config).newDecorator();
    }

    // --- pure decision logic (unit-pinned) -----------------------------------------------------

    /// What the retry rule decided for one attempt: whether to retry and with what delay.
    enum Kind {
        /// The response is not retryable; stop.
        NO_RETRY,
        /// A server stop-retry directive (negative pushback); stop.
        STOP,
        /// Retry with the policy's own exponential backoff.
        RETRY_DEFAULT,
        /// Retry after the server-requested delay.
        RETRY_DELAY
    }

    /// A retry decision: its [Kind] and, for [Kind#RETRY_DELAY], the server-requested delay.
    ///
    /// @param kind  the decision kind
    /// @param delay the requested delay for [Kind#RETRY_DELAY], else null
    record Decision(Kind kind, @Nullable Duration delay) {

        static Decision noRetry() {
            return new Decision(Kind.NO_RETRY, null);
        }

        static Decision stop() {
            return new Decision(Kind.STOP, null);
        }

        static Decision retryDefault() {
            return new Decision(Kind.RETRY_DEFAULT, null);
        }

        static Decision retryAfter(Duration delay) {
            return new Decision(Kind.RETRY_DELAY, delay);
        }
    }

    /// The gRPC retry decision from the parsed per-attempt signals, in the documented precedence.
    ///
    /// @param grpcStatus       the numeric gRPC status, or null when the attempt failed at the transport
    /// @param pushbackMs       the `grpc-retry-pushback-ms` value, or null when absent
    /// @param retryInfoDelay   the `RetryInfo` retry delay, or null when absent
    /// @param transportFailure true when the attempt failed with an exception and no gRPC status
    /// @param respectHints     whether the policy respects positive server backoff hints
    /// @return the decision
    static Decision decideGrpc(
            @Nullable Integer grpcStatus,
            @Nullable Long pushbackMs,
            @Nullable Duration retryInfoDelay,
            boolean transportFailure,
            boolean respectHints) {
        if (transportFailure) {
            // A connection reset or a per-attempt deadline: retry on the policy's own backoff.
            return Decision.retryDefault();
        }
        // A stop-retry directive overrides every other signal and holds even when hints are disabled.
        if (pushbackMs != null && pushbackMs < 0) {
            return Decision.stop();
        }
        var retryable = grpcStatus != null && RETRYABLE_GRPC.contains(grpcStatus);
        if (grpcStatus != null && grpcStatus == 8 && retryInfoDelay == null) {
            retryable = false;
        }
        if (!retryable) {
            return Decision.noRetry();
        }
        if (respectHints) {
            if (retryInfoDelay != null) {
                return Decision.retryAfter(retryInfoDelay);
            }
            if (pushbackMs != null && pushbackMs > 0) {
                return Decision.retryAfter(Duration.ofMillis(pushbackMs));
            }
        }
        return Decision.retryDefault();
    }

    /// The HTTP retry decision from the status alone. The `Retry-After` header is not read here, so this
    /// pure function stays a plain status-to-retryability mapping; see
    /// [#decideHttp(int, String, boolean)] for the decision with the header folded in.
    ///
    /// @param httpStatus       the response status code, or null when the attempt failed at the transport
    /// @param transportFailure true when the attempt failed with an exception and no response
    /// @return the decision
    static Decision decideHttp(@Nullable Integer httpStatus, boolean transportFailure) {
        if (transportFailure) {
            return Decision.retryDefault();
        }
        var retryable = httpStatus != null && RETRYABLE_HTTP.contains(httpStatus);
        return retryable ? Decision.retryDefault() : Decision.noRetry();
    }

    /// The HTTP decision for a received response: the status mapping of [#decideHttp(Integer, boolean)],
    /// with a retryable response's `Retry-After` header (numeric or RFC 1123 date) folded into a
    /// [Kind#RETRY_DELAY] when the policy respects server hints.
    ///
    /// @param httpStatus    the response status code
    /// @param retryAfter    the raw `Retry-After` header value, or null when absent
    /// @param respectHints  whether the policy respects positive server backoff hints
    /// @return the decision
    static Decision decideHttp(int httpStatus, @Nullable String retryAfter, boolean respectHints) {
        var decision = decideHttp(httpStatus, false);
        if (decision.kind() == Kind.RETRY_DEFAULT && respectHints) {
            var delay = parseRetryAfter(retryAfter);
            if (delay != null) {
                return Decision.retryAfter(delay);
            }
        }
        return decision;
    }

    /// The gRPC decision for a call that finished with a non-OK `status` and `trailers`, as surfaced by
    /// an Armeria gRPC client call. The pushback and `RetryInfo` are read from the trailers the call
    /// exposes, then handed to [#decideGrpc(Integer, Long, Duration, boolean, boolean)] exactly as the
    /// retry rule does from the raw HTTP/2 trailers.
    ///
    /// @param status        the call's final status
    /// @param trailers      the call's trailers, or null when none were exposed
    /// @param respectHints  whether the policy respects positive server backoff hints
    /// @return the decision
    static Decision decideGrpc(Status status, @Nullable Metadata trailers, boolean respectHints) {
        Long pushback = null;
        Duration retryInfo = null;
        if (trailers != null) {
            pushback = parseLong(trailers.get(PUSHBACK_KEY));
            var details = trailers.get(STATUS_DETAILS_KEY);
            if (details != null) {
                retryInfo = RetryInfoCodec.decodeRetryDelay(details);
            }
        }
        return decideGrpc(status.getCode().value(), pushback, retryInfo, false, respectHints);
    }

    /// Renders a [Decision] as the downstream [DeliveryResult] an exporter reports once retries are
    /// exhausted or declined: `NO_RETRY` and `STOP` are permanent, `RETRY_DEFAULT` is retryable, and
    /// `RETRY_DELAY` is retryable carrying the server's requested delay as the hint. Every result is
    /// marked downstream, since the endpoint (or the path to it) produced the outcome.
    ///
    /// @param decision   the decision to render
    /// @param message    the explanation
    /// @param cause      the diagnostic cause, may be null
    /// @param provenance the exporter's provenance
    /// @return the downstream rejection
    static DeliveryResult toDelivery(
            Decision decision, String message, @Nullable Throwable cause, Provenance provenance) {
        return switch (decision.kind()) {
            case NO_RETRY, STOP -> DeliveryResult.downstream(
                    Disposition.PERMANENT, DeliveryReason.LOCAL_FAILURE, message, cause, null, provenance);
            case RETRY_DEFAULT -> DeliveryResult.downstream(
                    Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, message, cause, null, provenance);
            case RETRY_DELAY -> DeliveryResult.downstream(
                    Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, message, cause, decision.delay(),
                    provenance);
        };
    }

    /// Maps a neutral [Decision] onto an Armeria [RetryDecision] against `backoff`.
    private static RetryDecision toArmeria(Decision decision, Backoff backoff) {
        return switch (decision.kind()) {
            case NO_RETRY, STOP -> RetryDecision.noRetry();
            case RETRY_DEFAULT -> RetryDecision.retry(backoff);
            case RETRY_DELAY -> RetryDecision.retry(Backoff.fixed(Math.max(0, decision.delay().toMillis())));
        };
    }

    /// Parses a decimal `long` header value, or null when absent or malformed.
    private static @Nullable Long parseLong(@Nullable String value) {
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value.strip());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /// Parses an OTLP/HTTP `Retry-After` header value into a positive delay from now, in both forms the
    /// spec allows: a numeric delta-seconds count, and an RFC 1123 absolute date. Returns null when the
    /// header is absent, unparseable, or resolves to a non-positive delay, so the caller falls back to
    /// the policy's own backoff.
    ///
    /// @param value the raw `Retry-After` header value, or null when absent
    /// @return the positive delay from now, or null
    static @Nullable Duration parseRetryAfter(@Nullable String value) {
        if (value == null) {
            return null;
        }
        var trimmed = value.strip();
        var seconds = parseLong(trimmed);
        if (seconds != null) {
            return seconds > 0 ? Duration.ofSeconds(seconds) : null;
        }
        try {
            var at = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME);
            var delayMillis = at.toInstant().toEpochMilli() - System.currentTimeMillis();
            return delayMillis > 0 ? Duration.ofMillis(delayMillis) : null;
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    /// Reads `name` from the trailers first, then the response headers (a trailers-only gRPC error
    /// carries its status metadata in the headers frame, so both must be consulted).
    private static @Nullable String signal(
            @Nullable ResponseHeaders headers, HttpHeaders trailers, String name) {
        var value = trailers.get(name);
        if (value == null && headers != null) {
            value = headers.get(name);
        }
        return value;
    }

    private static CompletionStage<RetryDecision> completed(RetryDecision decision) {
        return CompletableFuture.completedFuture(decision);
    }

    // --- Armeria rule adapters -----------------------------------------------------------------

    /// The gRPC retry rule: waits for the response trailers, extracts the gRPC status, pushback, and
    /// `RetryInfo` from the headers and trailers, and applies the precedence in [#decideGrpc].
    private static final class GrpcRetryRule implements RetryRule {

        private final Backoff backoff;
        private final boolean respectHints;

        GrpcRetryRule(Backoff backoff, boolean respectHints) {
            this.backoff = backoff;
            this.respectHints = respectHints;
        }

        @Override
        public boolean requiresResponseTrailers() {
            return true;
        }

        @Override
        public CompletionStage<RetryDecision> shouldRetry(
                ClientRequestContext ctx, @Nullable Throwable cause) {
            if (cause != null) {
                return completed(toArmeria(
                        decideGrpc(null, null, null, true, respectHints), backoff));
            }
            RequestLog log = ctx.log().getIfAvailable(
                    RequestLogProperty.RESPONSE_HEADERS, RequestLogProperty.RESPONSE_TRAILERS);
            HttpHeaders trailers = log != null ? log.responseTrailers() : HttpHeaders.of();
            ResponseHeaders headers = log != null ? log.responseHeaders() : null;
            Integer status = intOrNull(signal(headers, trailers, GRPC_STATUS));
            Long pushback = parseLong(signal(headers, trailers, PUSHBACK_MS));
            Duration retryInfo = RetryInfoCodec.decodeRetryDelay(signal(headers, trailers, STATUS_DETAILS_BIN));
            var decision = decideGrpc(status, pushback, retryInfo, false, respectHints);
            return completed(toArmeria(decision, backoff));
        }

        private static @Nullable Integer intOrNull(@Nullable String value) {
            var parsed = parseLong(value);
            return parsed == null ? null : Math.toIntExact(parsed);
        }
    }

    /// The HTTP retry rule: retries the retryable statuses, and when the policy respects server hints
    /// folds a retryable response's `Retry-After` header (numeric or RFC 1123 date) as the next backoff.
    private static final class HttpRetryRule implements RetryRule {

        private final Backoff backoff;
        private final boolean respectHints;

        HttpRetryRule(Backoff backoff, boolean respectHints) {
            this.backoff = backoff;
            this.respectHints = respectHints;
        }

        @Override
        public CompletionStage<RetryDecision> shouldRetry(
                ClientRequestContext ctx, @Nullable Throwable cause) {
            if (cause != null) {
                return completed(toArmeria(decideHttp(null, true), backoff));
            }
            RequestLog log = ctx.log().getIfAvailable(RequestLogProperty.RESPONSE_HEADERS);
            var decision = log == null
                    ? decideHttp(null, false)
                    : decideHttp(
                            log.responseHeaders().status().code(),
                            log.responseHeaders().get(RETRY_AFTER),
                            respectHints);
            return completed(toArmeria(decision, backoff));
        }
    }
}
