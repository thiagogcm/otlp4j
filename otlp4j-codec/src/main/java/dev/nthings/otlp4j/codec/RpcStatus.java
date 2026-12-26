package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import java.time.Duration;
import org.jspecify.annotations.Nullable;

/// The `google.rpc.Status` message, with which a server explains an error.
///
/// Its details may contain any message. The only one that means something for OTLP is `google.rpc.RetryInfo`.
///
/// @param code       the gRPC status code
/// @param message    what went wrong
/// @param retryDelay how long the client should wait before it tries again, or null when the details do not say
public record RpcStatus(int code, String message, @Nullable Duration retryDelay) {

    private static final int CODE = 1 << 3 | VARINT;
    private static final int MESSAGE = 2 << 3 | LENGTH_DELIMITED;
    private static final int DETAILS = 3 << 3 | LENGTH_DELIMITED;

    /// Of a `google.protobuf.Any`, which is a message together with the name of its type.
    private static final int ANY_TYPE_URL = 1 << 3 | LENGTH_DELIMITED;
    private static final int ANY_VALUE = 2 << 3 | LENGTH_DELIMITED;

    private static final String RETRY_INFO_TYPE = "/google.rpc.RetryInfo";
    private static final String RETRY_INFO_TYPE_URL = "type.googleapis.com" + RETRY_INFO_TYPE;
    private static final int RETRY_INFO_DELAY = 1 << 3 | LENGTH_DELIMITED;

    private static final int DURATION_SECONDS = 1 << 3 | VARINT;
    private static final int DURATION_NANOS = 2 << 3 | VARINT;

    public RpcStatus(int code, String message) {
        this(code, message, null);
    }

    /// Encodes the message in binary protobuf.
    public byte[] encode() {
        var out = new WireWriter(128 + message.length());
        if (retryDelay != null) {
            // The messages in each other all end here.
            var before = out.size();
            out.varint(DURATION_NANOS, retryDelay.getNano());
            out.varint(DURATION_SECONDS, retryDelay.getSeconds());
            out.message(RETRY_INFO_DELAY, before);
            out.message(ANY_VALUE, before);
            out.string(ANY_TYPE_URL, RETRY_INFO_TYPE_URL);
            out.message(DETAILS, before);
        }
        out.string(MESSAGE, message);
        out.varint(CODE, code);
        return out.toWireBytes().toByteArray();
    }

    /// Encodes the message. JSON leaves out the wait, for which OTLP/HTTP has a header.
    public byte[] encode(WireEncoding encoding) {
        return switch (encoding) {
            case PROTOBUF -> encode();
            case JSON -> JsonResponses.status(code, message);
        };
    }

    /// Reads a message in binary protobuf.
    ///
    /// @throws InvalidMessageException when `status` is not one
    public static RpcStatus decode(byte[] status) throws InvalidMessageException {
        var in = new WireReader(WireBytes.of(status));
        var code = 0;
        var message = "";
        byte[] retryInfo = null;
        try {
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case CODE -> code = in.varint32();
                    case MESSAGE -> message = in.string();
                    case DETAILS -> {
                        var found = retryInfo(in);
                        // The first one counts.
                        retryInfo = retryInfo == null ? found : retryInfo;
                    }
                    default -> in.skip(tag);
                }
            }
        } catch (MalformedMessageException e) {
            throw new InvalidMessageException(e.getMessage(), e);
        }
        return new RpcStatus(code, message, retryInfo == null ? null : retryDelay(retryInfo));
    }

    /// Reads one of the details.
    ///
    /// @return the encoded `google.rpc.RetryInfo`, or null when it is something else
    private static byte @Nullable [] retryInfo(WireReader in) {
        var typeUrl = "";
        var value = new byte[0];
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case ANY_TYPE_URL -> typeUrl = in.string();
                case ANY_VALUE -> value = in.bytes();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return typeUrl.endsWith(RETRY_INFO_TYPE) ? value : null;
    }

    /// Reads the wait from a `google.rpc.RetryInfo`. One that nobody can read asks for none.
    private static @Nullable Duration retryDelay(byte[] retryInfo) {
        var in = new WireReader(WireBytes.of(retryInfo));
        var seconds = 0L;
        var nanos = 0;
        try {
            while (in.find(RETRY_INFO_DELAY)) {
                var outer = in.enter();
                for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                    switch (tag) {
                        case DURATION_SECONDS -> seconds = in.varint();
                        case DURATION_NANOS -> nanos = in.varint32();
                        default -> in.skip(tag);
                    }
                }
                in.leave(outer);
            }
            return Duration.ofSeconds(seconds, nanos);
        } catch (MalformedMessageException | ArithmeticException e) {
            return null;
        }
    }
}
