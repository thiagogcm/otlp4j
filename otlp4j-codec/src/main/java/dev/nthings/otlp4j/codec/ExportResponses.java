package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import java.util.Map;

/// Converts between delivery results and OTLP export responses.
///
/// The responses of the four signals differ only in the name of the field that counts the rejected items. Binary
/// protobuf does not carry names, so there they are all the same.
public final class ExportResponses {

    /// The JSON name of that field.
    private static final Map<Signal<?>, String> REJECTED_ITEMS = Map.of(
            Signal.TRACES, "rejectedSpans",
            Signal.METRICS, "rejectedDataPoints",
            Signal.LOGS, "rejectedLogRecords",
            Signal.PROFILES, "rejectedProfiles");

    private static final int PARTIAL_SUCCESS = 1 << 3 | LENGTH_DELIMITED;
    private static final int REJECTED = 1 << 3 | VARINT;
    private static final int ERROR_MESSAGE = 2 << 3 | LENGTH_DELIMITED;

    private static final byte[] EMPTY_MESSAGE = {};

    private ExportResponses() {}

    /// Encodes the response for a result that is not a rejection, for which OTLP has errors instead.
    ///
    /// @param encoding the encoding of the request that the response answers
    /// @return the response, which must not be changed because the usual one is shared
    public static byte[] encode(Signal<?> signal, DeliveryResult result, WireEncoding encoding) {
        return switch (result) {
            case DeliveryResult.Accepted _ -> switch (encoding) {
                case PROTOBUF -> EMPTY_MESSAGE;
                case JSON -> JsonResponses.accepted();
            };
            case DeliveryResult.Partial(var rejected, var message) -> switch (encoding) {
                case PROTOBUF -> partial(rejected, message);
                case JSON -> JsonResponses.partial(REJECTED_ITEMS.get(signal), rejected, message);
            };
            case DeliveryResult.Rejected _ ->
                throw new IllegalArgumentException("a rejection is answered with an error, not with a response");
        };
    }

    private static byte[] partial(long rejected, String message) {
        var out = new WireWriter(32 + message.length());
        var before = out.size();
        out.string(ERROR_MESSAGE, message);
        out.varint(REJECTED, rejected);
        out.message(PARTIAL_SUCCESS, before);
        return out.toWireBytes().toByteArray();
    }

    /// Reads a response in binary protobuf. A partial success that names no rejected items and says nothing
    /// means the same as none, and some servers always send it. One with only a message is a warning about
    /// telemetry the server took.
    ///
    /// @throws InvalidMessageException when `response` is not one
    public static DeliveryResult decode(byte[] response) throws InvalidMessageException {
        if (response.length == 0) {
            return DeliveryResult.accepted();
        }
        var in = new WireReader(WireBytes.of(response));
        var rejected = 0L;
        var message = "";
        try {
            while (in.find(PARTIAL_SUCCESS)) {
                var outer = in.enter();
                for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                    switch (tag) {
                        case REJECTED -> rejected = in.varint();
                        case ERROR_MESSAGE -> message = in.string();
                        default -> in.skip(tag);
                    }
                }
                in.leave(outer);
            }
            if (rejected < 0) {
                throw new MalformedMessageException("the number of rejected items is negative");
            }
        } catch (MalformedMessageException e) {
            throw new InvalidMessageException(e.getMessage(), e);
        }
        return rejected == 0 && message.isEmpty()
                ? DeliveryResult.accepted()
                : DeliveryResult.partial(rejected, message);
    }
}
