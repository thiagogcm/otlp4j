package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.codec.InvalidMessageException;
import dev.nthings.otlp4j.codec.RpcStatus;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import org.jspecify.annotations.Nullable;

/// The trailers in which a gRPC server tells a client how long to wait before it retries. The receiver
/// writes both forms, so that a client that reads only one still honours the wait, and the exporter
/// reads both:
///
/// - `grpc-status-details-bin` carries an [RpcStatus] with the wait in a `RetryInfo`. The OTLP specification
///   defines this one.
/// - `grpc-retry-pushback-ms` carries milliseconds. A negative value means "do not retry".
public final class GrpcPushback {

    private static final Metadata.Key<String> PUSHBACK_MS =
            Metadata.Key.of("grpc-retry-pushback-ms", Metadata.ASCII_STRING_MARSHALLER);

    private static final Metadata.Key<byte[]> STATUS_DETAILS =
            Metadata.Key.of("grpc-status-details-bin", Metadata.BINARY_BYTE_MARSHALLER);

    private GrpcPushback() {}

    /// The trailers of an `UNAVAILABLE` answer that asks for a wait of `hint`, empty without a hint.
    public static Metadata trailers(@Nullable Duration hint) {
        var trailers = new Metadata();
        if (hint != null) {
            trailers.put(PUSHBACK_MS, Long.toString(hint.toMillis()));
            var status = new RpcStatus(
                    Status.Code.UNAVAILABLE.value(), "retry after " + hint.toMillis() + " ms", hint);
            trailers.put(STATUS_DETAILS, status.encode());
        }
        return trailers;
    }

    /// The `grpc-retry-pushback-ms` value, or null when it is absent or not a number.
    public static @Nullable Long pushbackMillis(Metadata trailers) {
        var value = trailers.get(PUSHBACK_MS);
        try {
            return value == null ? null : Long.valueOf(value.strip());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /// The positive wait that `grpc-status-details-bin` asks for, or null without one.
    public static @Nullable Duration retryDelay(Metadata trailers) {
        var details = trailers.get(STATUS_DETAILS);
        if (details == null) {
            return null;
        }
        try {
            var wait = RpcStatus.decode(details).retryDelay();
            return wait != null && wait.isPositive() ? wait : null;
        } catch (InvalidMessageException e) {
            // A trailer nobody can read asks for nothing.
            return null;
        }
    }
}
