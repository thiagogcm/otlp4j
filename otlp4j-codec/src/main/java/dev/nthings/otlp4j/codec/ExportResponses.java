package dev.nthings.otlp4j.codec;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import io.opentelemetry.proto.collector.trace.v1.ExportTracePartialSuccess;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import java.util.Map;

/// Converts between delivery results and OTLP export responses.
///
/// The responses of the four signals differ only in the name of the field that counts the rejected items. Binary
/// protobuf does not carry names, so there the response of traces stands for all of them.
public final class ExportResponses {

    /// The JSON name of that field.
    private static final Map<SignalDescriptor<?>, String> REJECTED_ITEMS = Map.of(
            SignalDescriptor.TRACES, "rejectedSpans",
            SignalDescriptor.METRICS, "rejectedDataPoints",
            SignalDescriptor.LOGS, "rejectedLogRecords",
            SignalDescriptor.PROFILES, "rejectedProfiles");

    private ExportResponses() {}

    /// Encodes the response for a result that is not a rejection, for which OTLP has errors instead.
    ///
    /// @param encoding the encoding of the request that the response answers
    public static byte[] encode(SignalDescriptor<?> signal, DeliveryResult result, WireEncoding encoding) {
        return switch (result) {
            case DeliveryResult.Accepted _ -> switch (encoding) {
                case PROTOBUF -> new byte[0];
                case JSON -> JsonResponses.accepted();
            };
            case DeliveryResult.Partial(var rejected, var message, var _) -> switch (encoding) {
                case PROTOBUF -> ExportTraceServiceResponse.newBuilder()
                        .setPartialSuccess(ExportTracePartialSuccess.newBuilder()
                                .setRejectedSpans(rejected)
                                .setErrorMessage(message))
                        .build()
                        .toByteArray();
                case JSON -> JsonResponses.partial(REJECTED_ITEMS.get(signal), rejected, message);
            };
            case DeliveryResult.Rejected _ ->
                throw new IllegalArgumentException("a rejection is answered with an error, not with a response");
        };
    }

    /// Reads a response in binary protobuf. A partial success that names no rejected items and says nothing
    /// means the same as none, and some servers always send it. One with only a message is a warning about
    /// telemetry the server took.
    public static DeliveryResult decode(byte[] response, Provenance provenance) throws InvalidProtocolBufferException {
        var partial = ExportTraceServiceResponse.parseFrom(response).getPartialSuccess();
        return partial.getRejectedSpans() == 0 && partial.getErrorMessage().isEmpty()
                ? DeliveryResult.accepted(provenance)
                : DeliveryResult.partial(partial.getRejectedSpans(), partial.getErrorMessage(), provenance);
    }
}
