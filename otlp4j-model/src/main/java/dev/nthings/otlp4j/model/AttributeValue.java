package dev.nthings.otlp4j.model;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/// The value of an attribute, or the body of a log record.
public sealed interface AttributeValue {

    record StringValue(String value) implements AttributeValue {}

    record BoolValue(boolean value) implements AttributeValue {}

    record LongValue(long value) implements AttributeValue {}

    record DoubleValue(double value) implements AttributeValue {}

    /// Copies the array on the way in and on the way out.
    record BytesValue(byte[] value) implements AttributeValue {
        public BytesValue {
            value = value.clone();
        }

        @Override
        public byte[] value() {
            return value.clone();
        }

        /// The number of bytes, without copying them.
        public int length() {
            return value.length;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof BytesValue other && Arrays.equals(value, other.value);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(value);
        }

        @Override
        public String toString() {
            return "BytesValue[" + value.length + " bytes]";
        }
    }

    record ArrayValue(List<AttributeValue> values) implements AttributeValue {
        public ArrayValue {
            values = List.copyOf(values);
        }
    }

    record KeyValueListValue(Map<String, AttributeValue> values) implements AttributeValue {
        public KeyValueListValue {
            values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
        }
    }

    /// The value of a key that was sent without one.
    record Empty() implements AttributeValue {
        private static final Empty INSTANCE = new Empty();
    }

    static AttributeValue of(String value) {
        return new StringValue(value);
    }

    static AttributeValue of(boolean value) {
        return new BoolValue(value);
    }

    static AttributeValue of(long value) {
        return new LongValue(value);
    }

    static AttributeValue of(double value) {
        return new DoubleValue(value);
    }

    static AttributeValue of(byte[] value) {
        return new BytesValue(value);
    }

    static AttributeValue of(List<AttributeValue> values) {
        return new ArrayValue(values);
    }

    static AttributeValue of(Map<String, AttributeValue> values) {
        return new KeyValueListValue(values);
    }

    static AttributeValue empty() {
        return Empty.INSTANCE;
    }
}
