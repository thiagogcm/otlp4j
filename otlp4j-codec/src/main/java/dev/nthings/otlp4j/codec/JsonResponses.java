package dev.nthings.otlp4j.codec;

import java.io.ByteArrayOutputStream;
import java.util.function.Consumer;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.json.JsonFactory;

/// Builds the messages that answer an OTLP/JSON request.
public final class JsonResponses {

    private static final JsonFactory JSON = new JsonFactory();

    private static final byte[] EMPTY_OBJECT = {'{', '}'};

    private JsonResponses() {}

    static byte[] accepted() {
        return EMPTY_OBJECT;
    }

    /// @param rejectedItems the name of the signal's field for the number of rejected items
    static byte[] partial(String rejectedItems, long rejected, String message) {
        return object(response -> response
                .writeObjectPropertyStart("partialSuccess")
                // ProtoJSON writes a 64-bit integer as a string.
                .writeStringProperty(rejectedItems, Long.toString(rejected))
                .writeStringProperty("errorMessage", message)
                .writeEndObject());
    }

    /// Builds the `google.rpc.Status` message of an error.
    ///
    /// @param code the gRPC status code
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
