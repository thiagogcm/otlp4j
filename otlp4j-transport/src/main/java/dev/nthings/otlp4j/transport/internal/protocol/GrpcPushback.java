package dev.nthings.otlp4j.transport.internal.protocol;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.RetryInfo;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import org.jspecify.annotations.Nullable;

/// The trailers in which a gRPC server tells a client how long to wait before it retries. The receiver
/// writes both forms, so that a client that reads only one still honours the wait, and the exporter
/// reads both:
///
/// - `grpc-status-details-bin` carries a [com.google.rpc.Status] whose details may hold a [RetryInfo].
///   The OTLP specification defines this one.
/// - `grpc-retry-pushback-ms` carries milliseconds. A negative value means "do not retry".
public final class GrpcPushback {

    public static final Metadata.Key<String> PUSHBACK_MS =
            Metadata.Key.of("grpc-retry-pushback-ms", Metadata.ASCII_STRING_MARSHALLER);

    public static final Metadata.Key<byte[]> STATUS_DETAILS =
            Metadata.Key.of("grpc-status-details-bin", Metadata.BINARY_BYTE_MARSHALLER);

    private GrpcPushback() {}

    /// The trailers of an `UNAVAILABLE` answer that asks for a wait of `hint`, empty without a hint.
    public static Metadata trailers(@Nullable Duration hint) {
        var trailers = new Metadata();
        if (hint != null) {
            var retryInfo = RetryInfo.newBuilder()
                    .setRetryDelay(com.google.protobuf.Duration.newBuilder()
                            .setSeconds(hint.getSeconds())
                            .setNanos(hint.getNano()))
                    .build();
            trailers.put(PUSHBACK_MS, Long.toString(hint.toMillis()));
            trailers.put(STATUS_DETAILS, com.google.rpc.Status.newBuilder()
                    .setCode(Status.Code.UNAVAILABLE.value())
                    .setMessage("retry after " + hint.toMillis() + " ms")
                    .addDetails(Any.pack(retryInfo))
                    .build()
                    .toByteArray());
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

    /// The positive wait a [RetryInfo] in `grpc-status-details-bin` asks for, or null without one.
    public static @Nullable Duration retryDelay(Metadata trailers) {
        var details = trailers.get(STATUS_DETAILS);
        if (details == null) {
            return null;
        }
        try {
            for (var detail : com.google.rpc.Status.parseFrom(details).getDetailsList()) {
                if (detail.is(RetryInfo.class)) {
                    var delay = detail.unpack(RetryInfo.class).getRetryDelay();
                    var wait = Duration.ofSeconds(delay.getSeconds(), delay.getNanos());
                    return wait.isPositive() ? wait : null;
                }
            }
        } catch (InvalidProtocolBufferException e) {
            // A trailer nobody can read asks for nothing.
        }
        return null;
    }
}
