package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import java.io.ByteArrayOutputStream;
import java.util.function.Consumer;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.json.JsonFactory;

/// Builds the messages that answer an OTLP/JSON request.
public final class JsonResponses {

    private static final JsonFactory JSON = new JsonFactory();

    private JsonResponses() {}

    /// Builds the export response for `result`, the JSON counterpart of [DeliveryResultResponses].
    ///
    /// @param result        the delivery result, which is not a [DeliveryResult.Rejected]
    /// @param rejectedItems the name of the signal's field for the number of rejected items
    /// @return the encoded response
    static byte[] export(DeliveryResult result, String rejectedItems) {
        return switch (result) {
            case DeliveryResult.Accepted _ -> object(_ -> { });
            case DeliveryResult.Partial(var rejected, var message, var _) -> object(response -> response
                    .writeObjectPropertyStart("partialSuccess")
                    // ProtoJSON writes a 64-bit integer as a string.
                    .writeStringProperty(rejectedItems, Long.toString(rejected))
                    .writeStringProperty("errorMessage", message)
                    .writeEndObject());
            case DeliveryResult.Rejected _ -> throw DeliveryResultResponses.rejectedNotMapped();
        };
    }

    /// Builds the `google.rpc.Status` message of an error.
    ///
    /// @param code    the gRPC status code
    /// @param message what went wrong
    /// @return the encoded message
    public static byte[] status(int code, String message) {
        return object(status -> status
                .writeNumberProperty("code", code)
                .writeStringProperty("message", message));
    }

    private static byte[] object(Consumer<JsonGenerator> properties) {
        var bytes = new ByteArrayOutputStream();
        try (var out = JSON.createGenerator(ObjectWriteContext.empty(), bytes)) {
            out.writeStartObject();
            properties.accept(out);
            out.writeEndObject();
        }
        return bytes.toByteArray();
    }
}
