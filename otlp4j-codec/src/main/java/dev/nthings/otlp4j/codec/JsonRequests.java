package dev.nthings.otlp4j.codec;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.WireFormat;
import java.math.BigDecimal;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.TokenStreamFactory;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.core.sym.PropertyNameMatcher;
import tools.jackson.core.util.JsonRecyclerPools;
import tools.jackson.core.util.Named;

/// Translates one OTLP/JSON message into the binary encoding of the same message.
///
/// OTLP/JSON is [ProtoJSON](https://protobuf.dev/programming-guides/json/), except that trace, span and
/// profile ids are hexadecimal instead of base64, enum values are numbers and never names, fields go by
/// their lowerCamelCase name only, and unknown fields are ignored.
///
/// The message descriptor drives the translation, so it covers every field of the bundled schemas. The
/// result is binary because protobuf sets a field that is only known by its descriptor through
/// reflection, which would have to be declared to a native image for every message.
final class JsonRequests {

    /// The `bytes` fields that OTLP/JSON writes in hexadecimal. The specification names the trace and span
    /// ids. The OpenTelemetry Collector treats the profile id alike.
    private static final Set<String> HEX_FIELDS = Set.of("traceId", "spanId", "parentSpanId", "profileId");

    /// Longer than any way to write a 64-bit integer that a client has a reason to use.
    private static final int MAX_INTEGER_LENGTH = 64;

    /// The decimal digits of the largest unsigned 64-bit integer.
    private static final int MAX_INTEGER_DIGITS = 20;

    private static final JsonFactory JSON = JsonFactory.builder()
            // JSON between systems is always UTF-8 (RFC 8259).
            .disable(TokenStreamFactory.Feature.CHARSET_DETECTION)
            // Reuses buffers across threads, as each request runs on a virtual thread of its own.
            .recyclerPool(JsonRecyclerPools.sharedStripedArrayPool())
            .build();

    private static final Map<Descriptor, Fields> FIELDS = new ConcurrentHashMap<>();

    private final JsonParser in;
    private final ProtobufWriter out;
    /// How many bytes the length of the last message in each field took.
    private final Map<FieldDescriptor, Integer> lengthBytes = new HashMap<>();

    private JsonRequests(JsonParser in, ProtobufWriter out) {
        this.in = in;
        this.out = out;
    }

    /// Translates a message of the given type.
    ///
    /// @param json the message as UTF-8 JSON
    /// @param type the type of the message
    /// @return the message in binary protobuf
    /// @throws InvalidProtocolBufferException when `json` is not such a message
    static WireBytes toProtobuf(byte[] json, Descriptor type) throws InvalidProtocolBufferException {
        // Protobuf takes about half as many bytes as the same message in JSON.
        var out = new ProtobufWriter(json.length / 2);
        try (var in = JSON.createParser(ObjectReadContext.empty(), json)) {
            try {
                in.nextToken();
                new JsonRequests(in, out).message(type);
                if (in.nextToken() != null) {
                    throw new IllegalArgumentException("expected the end of the document");
                }
            } catch (JacksonException e) {
                var location = in.currentLocation();
                throw new InvalidProtocolBufferException("invalid JSON at line %d, column %d"
                        .formatted(location.getLineNr(), location.getColumnNr()), e);
            } catch (IllegalArgumentException e) {
                // The path is a JSON Pointer (RFC 6901), which is empty for the document itself.
                var path = in.streamReadContext().pathAsPointer().toString();
                throw new InvalidProtocolBufferException(
                        path.isEmpty() ? e.getMessage() : e.getMessage() + " at " + path, e);
            }
        }
        return out.toWireBytes();
    }

    /// Translates the message that starts at the current token.
    private void message(Descriptor type) {
        expect(JsonToken.START_OBJECT, "an object");
        var fields = FIELDS.computeIfAbsent(type, Fields::of);
        while (true) {
            var match = in.nextNameMatchAndToken(fields.names());
            switch (match) {
                case PropertyNameMatcher.MATCH_END_OBJECT -> {
                    return;
                }
                case PropertyNameMatcher.MATCH_UNKNOWN_NAME -> {
                    in.nextToken();
                    in.skipChildren();
                }
                default -> field(fields.descriptors().get(match));
            }
        }
    }

    private void field(FieldDescriptor field) {
        if (in.currentToken() == JsonToken.VALUE_NULL) {
            // Stands for a field that is not set.
            return;
        }
        if (!field.isRepeated()) {
            tag(field, field.getLiteType().getWireType());
            value(field);
            return;
        }
        expect(JsonToken.START_ARRAY, "an array");
        if (in.nextToken() == JsonToken.END_ARRAY) {
            return;
        }
        if (field.isPacked()) {
            tag(field, WireFormat.WIRETYPE_LENGTH_DELIMITED);
            withLength(field, () -> {
                do {
                    value(field);
                } while (in.nextToken() != JsonToken.END_ARRAY);
            });
        } else {
            do {
                tag(field, field.getLiteType().getWireType());
                value(field);
            } while (in.nextToken() != JsonToken.END_ARRAY);
        }
    }

    private void tag(FieldDescriptor field, int wireType) {
        out.varint((long) field.getNumber() << 3 | wireType);
    }

    /// Writes what `content` writes, with its length in front.
    private void withLength(FieldDescriptor field, Runnable content) {
        var expected = lengthBytes.getOrDefault(field, 1);
        var start = out.startMessage(expected);
        content.run();
        var needed = out.endMessage(start, expected);
        if (needed != expected) {
            lengthBytes.put(field, needed);
        }
    }

    private void value(FieldDescriptor field) {
        switch (field.getType()) {
            case MESSAGE -> withLength(field, () -> message(field.getMessageType()));
            case STRING -> {
                expect(JsonToken.VALUE_STRING, "a string");
                out.string(in.getStringCharacters(), in.getStringOffset(), in.getStringLength());
            }
            case BYTES -> out.bytes(HEX_FIELDS.contains(field.getJsonName()) ? hex() : base64());
            case BOOL -> out.varint(bool() ? 1 : 0);
            case DOUBLE -> out.fixed64(Double.doubleToRawLongBits(decimal()));
            case FLOAT -> out.fixed32(Float.floatToRawIntBits((float) decimal()));
            case ENUM, INT32 -> out.varint(integer(true, 32));
            case INT64 -> out.varint(integer(true, 64));
            case UINT32 -> out.varint(integer(false, 32));
            case UINT64 -> out.varint(integer(false, 64));
            case SINT32 -> out.varint(CodedOutputStream.encodeZigZag64(integer(true, 32)));
            case SINT64 -> out.varint(CodedOutputStream.encodeZigZag64(integer(true, 64)));
            case FIXED32 -> out.fixed32((int) integer(false, 32));
            case SFIXED32 -> out.fixed32((int) integer(true, 32));
            case FIXED64 -> out.fixed64(integer(false, 64));
            case SFIXED64 -> out.fixed64(integer(true, 64));
            case GROUP -> throw new IllegalStateException("proto3 has no groups");
        }
    }

    private byte[] hex() {
        expect(JsonToken.VALUE_STRING, "a string");
        try {
            return HexFormat.of().parseHex(in.getString());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("expected a hexadecimal string", e);
        }
    }

    /// Reads base64 in the standard or the URL-safe alphabet, with or without padding, as ProtoJSON does.
    private byte[] base64() {
        expect(JsonToken.VALUE_STRING, "a string");
        try {
            return Base64.getDecoder().decode(in.getString().replace('-', '+').replace('_', '/'));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("expected a base64 string", e);
        }
    }

    private boolean bool() {
        if (!in.currentToken().isBoolean()) {
            throw new IllegalArgumentException("expected a boolean");
        }
        return in.getBooleanValue();
    }

    /// Reads a floating-point number. ProtoJSON writes `NaN` and the infinities as strings, and accepts
    /// any other number as one.
    private double decimal() {
        if (in.currentToken() == JsonToken.VALUE_NUMBER_FLOAT) {
            return in.getDoubleValue();
        }
        try {
            // An integer is read as text too, because Jackson drops the sign of -0.
            return Double.parseDouble(in.getString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("expected a number", e);
        }
    }

    /// Reads an integer. ProtoJSON writes a 64-bit one as a string, and accepts a number or a string for
    /// either size.
    private long integer(boolean signed, int bits) {
        try {
            var value = parse(in.getString(), signed);
            // Shifting the unused bits out and back in changes a value that needs them.
            var unused = Long.SIZE - bits;
            if (value == (signed ? value << unused >> unused : value << unused >>> unused)) {
                return value;
            }
        } catch (NumberFormatException e) {
            // Reported below, like an integer that is out of range.
        }
        throw new IllegalArgumentException(
                "expected " + (signed ? "a signed " : "an unsigned ") + bits + "-bit integer");
    }

    private static long parse(String text, boolean signed) {
        try {
            return signed ? Long.parseLong(text) : Long.parseUnsignedLong(text);
        } catch (NumberFormatException e) {
            var digits = digits(text);
            return signed ? Long.parseLong(digits) : Long.parseUnsignedLong(digits);
        }
    }

    /// Writes out an integer that has an exponent or a zero fraction. Python writes a timestamp it has
    /// computed as a float that way: `1.7e+18`.
    private static String digits(String text) {
        if (text.length() <= MAX_INTEGER_LENGTH) {
            var number = new BigDecimal(text);
            // Checked before any arithmetic, which overflows or takes forever on 1e999999999.
            if ((long) number.precision() - number.scale() <= MAX_INTEGER_DIGITS) {
                number = number.stripTrailingZeros();
                if (number.scale() <= 0) {
                    return number.toPlainString();
                }
            }
        }
        throw new NumberFormatException();
    }

    private void expect(JsonToken token, String expected) {
        if (in.currentToken() != token) {
            throw new IllegalArgumentException("expected " + expected);
        }
    }

    /// The fields of a message type.
    ///
    /// @param names       matches the JSON name of a field against the bytes of a document, and gives its
    ///                    index in `descriptors`
    private record Fields(PropertyNameMatcher names, List<FieldDescriptor> descriptors) {

        static Fields of(Descriptor type) {
            var descriptors = type.getFields();
            var names = descriptors.stream().map(FieldDescriptor::getJsonName).map(Named::fromString).toList();
            return new Fields(JSON.constructNameMatcher(names, false), descriptors);
        }
    }
}
