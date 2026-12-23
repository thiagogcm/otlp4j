package dev.nthings.otlp4j.codec;

import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.WireFormat;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;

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

    /// The fields of each message by their JSON name.
    private static final Map<Descriptor, Map<String, FieldDescriptor>> FIELDS = new ConcurrentHashMap<>();

    private final JsonReader in;
    private final Buffer buffer;
    private final CodedOutputStream out;

    private JsonRequests(byte[] json) {
        // Kept at Gson's default strictness. The strictest one refuses unpaired surrogates, which JavaScript
        // clients send when they cut a string in the middle of an emoji.
        in = new JsonReader(new InputStreamReader(new ByteArrayInputStream(json), StandardCharsets.UTF_8));
        // Protobuf takes about half as many bytes as the same message in JSON.
        buffer = new Buffer(json.length / 2);
        out = CodedOutputStream.newInstance(buffer);
    }

    /// Translates a message of the given type.
    ///
    /// @param json the message as UTF-8 JSON
    /// @param type the type of the message
    /// @return the message in binary protobuf
    /// @throws InvalidProtocolBufferException when `json` is not such a message
    static byte[] toProtobuf(byte[] json, Descriptor type) throws InvalidProtocolBufferException {
        var request = new JsonRequests(json);
        try {
            request.message(type);
            // Fails unless the document ends here.
            request.in.peek();
            request.out.flush();
            return request.buffer.toByteArray();
        } catch (IOException e) {
            throw new InvalidProtocolBufferException("invalid JSON at path " + request.in.getPath());
        } catch (IllegalStateException e) {
            // Gson says what it expected and where, and links to its own manual on a second line.
            throw new InvalidProtocolBufferException(e.getMessage().lines().findFirst().orElseThrow());
        } catch (IllegalArgumentException e) {
            throw new InvalidProtocolBufferException(e.getMessage() + " at path " + request.in.getPreviousPath());
        }
    }

    private void message(Descriptor type) throws IOException {
        var fields = FIELDS.computeIfAbsent(type, JsonRequests::fieldsByJsonName);
        in.beginObject();
        while (in.hasNext()) {
            var field = fields.get(in.nextName());
            // A null stands for a field that is not set.
            if (field == null || in.peek() == JsonToken.NULL) {
                in.skipValue();
            } else if (field.isRepeated()) {
                in.beginArray();
                while (in.hasNext()) {
                    value(field);
                }
                in.endArray();
            } else {
                value(field);
            }
        }
        in.endObject();
    }

    private static Map<String, FieldDescriptor> fieldsByJsonName(Descriptor type) {
        return type.getFields().stream()
                .collect(Collectors.toUnmodifiableMap(FieldDescriptor::getJsonName, Function.identity()));
    }

    /// Translates one value. A repeated number is written without packing, which every protobuf parser
    /// accepts.
    private void value(FieldDescriptor field) throws IOException {
        var number = field.getNumber();
        switch (field.getType()) {
            case MESSAGE -> {
                out.writeTag(number, WireFormat.WIRETYPE_LENGTH_DELIMITED);
                out.flush();
                var start = buffer.reserveLength();
                message(field.getMessageType());
                out.flush();
                buffer.fillLength(start);
            }
            // Encoded here because protobuf logs a warning for each unpaired surrogate.
            case STRING -> out.writeByteArray(number, string().getBytes(StandardCharsets.UTF_8));
            case BYTES -> out.writeByteArray(number, HEX_FIELDS.contains(field.getJsonName()) ? hex() : base64());
            case BOOL -> out.writeBool(number, in.nextBoolean());
            case DOUBLE -> out.writeDouble(number, Double.parseDouble(in.nextString()));
            case FLOAT -> out.writeFloat(number, Float.parseFloat(in.nextString()));
            case ENUM, INT32 -> out.writeInt32(number, (int) integer(true, 32));
            case SINT32 -> out.writeSInt32(number, (int) integer(true, 32));
            case SFIXED32 -> out.writeSFixed32(number, (int) integer(true, 32));
            case UINT32 -> out.writeUInt32(number, (int) integer(false, 32));
            case FIXED32 -> out.writeFixed32(number, (int) integer(false, 32));
            case INT64 -> out.writeInt64(number, integer(true, 64));
            case SINT64 -> out.writeSInt64(number, integer(true, 64));
            case SFIXED64 -> out.writeSFixed64(number, integer(true, 64));
            case UINT64 -> out.writeUInt64(number, integer(false, 64));
            case FIXED64 -> out.writeFixed64(number, integer(false, 64));
            case GROUP -> throw new IllegalStateException("proto3 has no groups");
        }
    }

    private String string() throws IOException {
        // Gson would also read a number as a string.
        if (in.peek() != JsonToken.STRING) {
            throw new IllegalArgumentException("expected a string but was " + in.peek());
        }
        return in.nextString();
    }

    private byte[] hex() throws IOException {
        var text = string();
        try {
            return HexFormat.of().parseHex(text);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("expected a hexadecimal string", e);
        }
    }

    /// Reads base64 in the standard or the URL-safe alphabet, with or without padding, as ProtoJSON does.
    private byte[] base64() throws IOException {
        var text = string().replace('-', '+').replace('_', '/');
        try {
            return Base64.getDecoder().decode(text);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("expected a base64 string", e);
        }
    }

    /// Reads an integer. ProtoJSON writes a 64-bit one as a string, and accepts a number or a string for
    /// either size.
    private long integer(boolean signed, int bits) throws IOException {
        var text = in.nextString();
        try {
            var value = parse(text, signed);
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
            var number = new BigDecimal(text).stripTrailingZeros();
            // Checked first because 1e999999999 has as many digits as it says.
            if (number.scale() <= 0 && (long) number.precision() - number.scale() <= MAX_INTEGER_DIGITS) {
                return number.toPlainString();
            }
        }
        throw new NumberFormatException();
    }

    /// The translated message. A nested message follows its length, which is only known once the message
    /// has been written, so the length goes into bytes that were set aside for it.
    private static final class Buffer extends ByteArrayOutputStream {

        /// The bytes of the longest 32-bit varint. A shorter length is padded, which protobuf parsers
        /// accept.
        private static final int LENGTH_BYTES = 5;

        Buffer(int size) {
            super(size);
        }

        /// Sets the bytes of a length aside, and returns where the bytes it counts start.
        int reserveLength() {
            writeBytes(new byte[LENGTH_BYTES]);
            return count;
        }

        void fillLength(int start) {
            var length = count - start;
            for (var i = 0; i < LENGTH_BYTES; i++) {
                var more = i < LENGTH_BYTES - 1 ? 0x80 : 0;
                buf[start - LENGTH_BYTES + i] = (byte) (length >>> 7 * i & 0x7f | more);
            }
        }
    }
}
