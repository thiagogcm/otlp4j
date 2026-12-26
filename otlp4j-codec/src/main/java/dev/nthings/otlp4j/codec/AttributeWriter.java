package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.AttributeReader.ARRAY;
import static dev.nthings.otlp4j.codec.AttributeReader.BOOL;
import static dev.nthings.otlp4j.codec.AttributeReader.BYTES;
import static dev.nthings.otlp4j.codec.AttributeReader.DOUBLE;
import static dev.nthings.otlp4j.codec.AttributeReader.ELEMENTS;
import static dev.nthings.otlp4j.codec.AttributeReader.INT;
import static dev.nthings.otlp4j.codec.AttributeReader.KEY;
import static dev.nthings.otlp4j.codec.AttributeReader.KEY_REFERENCE;
import static dev.nthings.otlp4j.codec.AttributeReader.KEY_VALUE_LIST;
import static dev.nthings.otlp4j.codec.AttributeReader.STRING;
import static dev.nthings.otlp4j.codec.AttributeReader.STRING_REFERENCE;
import static dev.nthings.otlp4j.codec.AttributeReader.VALUE;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;

/// Writes attributes and their values, which an [AttributeReader] reads.
final class AttributeWriter {

    private AttributeWriter() {}

    /// Writes attributes as a repeated field.
    static void attributes(WireWriter out, int tag, Attributes attributes) {
        attributes(out, tag, attributes, StringIndex.NONE);
    }

    static void attributes(WireWriter out, int tag, Attributes attributes, StringIndex strings) {
        for (var i = attributes.size() - 1; i >= 0; i--) {
            var before = out.size();
            var key = attributes.key(i);
            var reference = strings.of(key);
            if (reference >= 0) {
                out.varint(KEY_REFERENCE, reference);
            }
            value(out, VALUE, attributes.value(i), strings);
            if (reference < 0) {
                out.key(KEY, key);
            }
            out.message(tag, before);
        }
    }

    /// Writes a value as a field, also when it is [AttributeValue.Empty].
    static void value(WireWriter out, int tag, AttributeValue value) {
        value(out, tag, value, StringIndex.NONE);
    }

    private static void value(WireWriter out, int tag, AttributeValue value, StringIndex strings) {
        var before = out.size();
        content(out, value, strings);
        out.message(tag, before);
    }

    /// Writes the fields of a value without what makes them one message.
    static void content(WireWriter out, AttributeValue value, StringIndex strings) {
        switch (value) {
            case AttributeValue.StringValue(var string) -> {
                var reference = strings.of(string);
                if (reference < 0) {
                    out.putString(STRING, string);
                } else {
                    out.putVarint(STRING_REFERENCE, reference);
                }
            }
            case AttributeValue.BoolValue(var bool) -> out.putVarint(BOOL, bool ? 1 : 0);
            case AttributeValue.LongValue(var number) -> out.putVarint(INT, number);
            case AttributeValue.DoubleValue(var number) -> out.putFloat64(DOUBLE, number);
            case AttributeValue.BytesValue(var bytes) -> out.putBytes(BYTES, bytes);
            case AttributeValue.ArrayValue(var elements) -> {
                var before = out.size();
                for (var i = elements.size() - 1; i >= 0; i--) {
                    value(out, ELEMENTS, elements.get(i), strings);
                }
                out.message(ARRAY, before);
            }
            case AttributeValue.KeyValueListValue(var elements) -> {
                var before = out.size();
                attributes(out, ELEMENTS, elements, strings);
                out.message(KEY_VALUE_LIST, before);
            }
            case AttributeValue.Empty() -> {}
        }
    }
}
