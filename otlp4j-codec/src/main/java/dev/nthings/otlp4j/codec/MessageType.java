package dev.nthings.otlp4j.codec;

import java.util.List;
import org.jspecify.annotations.Nullable;

/// What a protobuf message of OTLP looks like: its fields, by number and by JSON name.
///
/// The types in [OtlpMessages] take the place of the descriptors that protobuf generates, which a reader of raw
/// requests would otherwise need the whole protobuf library for.
final class MessageType {

    /// How the value of a field is written.
    enum Kind {
        MESSAGE(WireType.LENGTH_DELIMITED),
        STRING(WireType.LENGTH_DELIMITED),
        BYTES(WireType.LENGTH_DELIMITED),
        /// Bytes that OTLP/JSON writes in hexadecimal and not in base64.
        ID(WireType.LENGTH_DELIMITED),
        BOOL(WireType.VARINT),
        /// A number that JSON writes as one too, never as a name.
        ENUM(WireType.VARINT),
        INT32(WireType.VARINT),
        INT64(WireType.VARINT),
        UINT32(WireType.VARINT),
        UINT64(WireType.VARINT),
        SINT32(WireType.VARINT),
        FIXED32(WireType.FIXED32),
        FIXED64(WireType.FIXED64),
        SFIXED64(WireType.FIXED64),
        DOUBLE(WireType.FIXED64);

        final int wireType;

        Kind(int wireType) {
            this.wireType = wireType;
        }
    }

    /// @param name     the name in JSON
    /// @param repeated whether it holds any number of values
    /// @param message  the type of its messages, or null when it holds none
    record Field(int number, String name, Kind kind, boolean repeated, @Nullable MessageType message) {

        /// A field with any number of values of this kind.
        Field many() {
            return new Field(number, name, kind, true, message);
        }

        /// Whether its values are written together behind one tag. A reader takes them one by one as well.
        boolean isPacked() {
            return repeated && kind.wireType != WireType.LENGTH_DELIMITED;
        }

        /// The tag that this version writes in front of its values.
        int tag() {
            return WireType.tag(number, isPacked() ? WireType.LENGTH_DELIMITED : kind.wireType);
        }
    }

    private List<Field> fields = List.of();
    private @Nullable Field[] byNumber = {};
    /// One bit for each number of [#oneOf].
    private long alternatives;

    static Field field(int number, String name, Kind kind) {
        return new Field(number, name, kind, false, null);
    }

    static Field field(int number, String name, MessageType message) {
        return new Field(number, name, Kind.MESSAGE, false, message);
    }

    /// Gives this type its fields. It is apart from the constructor because types refer to each other in circles.
    MessageType define(Field... fields) {
        this.fields = List.of(fields);
        var highest = 0;
        for (var field : fields) {
            highest = Math.max(highest, field.number());
        }
        byNumber = new Field[highest + 1];
        for (var field : fields) {
            byNumber[field.number()] = field;
        }
        return this;
    }

    /// Declares that a message has at most one of the fields with these numbers: a `oneof`. The last one that is
    /// written counts.
    MessageType oneOf(int... numbers) {
        for (var number : numbers) {
            alternatives |= 1L << number;
        }
        return this;
    }

    /// Whether the field with this number belongs to the `oneof` of this type.
    boolean isAlternative(int number) {
        return number < Long.SIZE && (alternatives & 1L << number) != 0;
    }

    List<Field> fields() {
        return fields;
    }

    /// The field with this number, or null when this version does not know it.
    @Nullable Field field(int number) {
        return number < byNumber.length ? byNumber[number] : null;
    }
}
