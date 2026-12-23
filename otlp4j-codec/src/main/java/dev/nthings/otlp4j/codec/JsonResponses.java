package dev.nthings.otlp4j.codec;

import com.google.gson.JsonObject;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import java.nio.charset.StandardCharsets;

/// Builds the messages that answer an OTLP/JSON request.
public final class JsonResponses {

    private JsonResponses() {}

    /// Builds the export response for `result`, the JSON counterpart of [DeliveryResultResponses].
    ///
    /// @param result        the delivery result, which is not a [DeliveryResult.Rejected]
    /// @param rejectedItems the name of the signal's field for the number of rejected items
    /// @return the encoded response
    static byte[] export(DeliveryResult result, String rejectedItems) {
        var response = new JsonObject();
        switch (result) {
            case DeliveryResult.Accepted _ -> { }
            case DeliveryResult.Partial(var rejected, var message, var _) -> {
                var partial = new JsonObject();
                // ProtoJSON writes a 64-bit integer as a string.
                partial.addProperty(rejectedItems, Long.toString(rejected));
                partial.addProperty("errorMessage", message);
                response.add("partialSuccess", partial);
            }
            case DeliveryResult.Rejected _ -> throw DeliveryResultResponses.rejectedNotMapped();
        }
        return encode(response);
    }

    /// Builds the `google.rpc.Status` message of an error.
    ///
    /// @param code    the gRPC status code
    /// @param message what went wrong
    /// @return the encoded message
    public static byte[] status(int code, String message) {
        var status = new JsonObject();
        status.addProperty("code", code);
        status.addProperty("message", message);
        return encode(status);
    }

    private static byte[] encode(JsonObject message) {
        return message.toString().getBytes(StandardCharsets.UTF_8);
    }
}
