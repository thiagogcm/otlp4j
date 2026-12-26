package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import java.util.ArrayList;

/// Reads attributes and their values.
final class AttributeReader {

    static final int KEY = 1 << 3 | WireType.LENGTH_DELIMITED;
    static final int VALUE = 2 << 3 | WireType.LENGTH_DELIMITED;
    static final int KEY_REFERENCE = 3 << 3 | WireType.VARINT;

    static final int STRING = 1 << 3 | WireType.LENGTH_DELIMITED;
    static final int BOOL = 2 << 3 | WireType.VARINT;
    static final int INT = 3 << 3 | WireType.VARINT;
    static final int DOUBLE = 4 << 3 | WireType.FIXED64;
    static final int ARRAY = 5 << 3 | WireType.LENGTH_DELIMITED;
    static final int KEY_VALUE_LIST = 6 << 3 | WireType.LENGTH_DELIMITED;
    static final int BYTES = 7 << 3 | WireType.LENGTH_DELIMITED;
    static final int STRING_REFERENCE = 8 << 3 | WireType.VARINT;

    /// The elements of an array, and those of a list of attributes.
    static final int ELEMENTS = 1 << 3 | WireType.LENGTH_DELIMITED;

    private AttributeReader() {}

    /// Reads one attribute, and adds it to `attributes`.
    static void attribute(WireReader in, Attributes.Builder attributes) {
        attribute(in, StringTable.NONE, attributes);
    }

    static void attribute(WireReader in, StringTable strings, Attributes.Builder attributes) {
        var key = "";
        var reference = 0;
        var value = AttributeValue.empty();
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case KEY -> key = in.key();
                case VALUE -> value = value(in, strings);
                case KEY_REFERENCE -> reference = in.varint32();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        var referred = reference == 0 ? null : strings.get(reference);
        attributes.put(referred == null ? key : referred, value);
    }

    /// Reads a value. The last one counts when there are several.
    static AttributeValue value(WireReader in, StringTable strings) {
        var value = AttributeValue.empty();
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case STRING -> value = AttributeValue.of(in.string());
                case BOOL -> value = AttributeValue.of(in.bool());
                case INT -> value = AttributeValue.of(in.varint());
                case DOUBLE -> value = AttributeValue.of(in.float64());
                case ARRAY -> value = array(in, strings);
                case KEY_VALUE_LIST -> value = keyValueList(in, strings);
                case BYTES -> value = AttributeValue.of(in.bytes());
                case STRING_REFERENCE -> {
                    var string = strings.get(in.varint32());
                    value = string == null ? AttributeValue.empty() : AttributeValue.of(string);
                }
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return value;
    }

    private static AttributeValue array(WireReader in, StringTable strings) {
        var elements = new ArrayList<AttributeValue>();
        var outer = in.enter();
        while (in.find(ELEMENTS)) {
            elements.add(value(in, strings));
        }
        in.leave(outer);
        return AttributeValue.of(elements);
    }

    private static AttributeValue keyValueList(WireReader in, StringTable strings) {
        var elements = Attributes.builder();
        var outer = in.enter();
        while (in.find(ELEMENTS)) {
            attribute(in, strings, elements);
        }
        in.leave(outer);
        return AttributeValue.of(elements.build());
    }
}
