package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

/// The tags of the fields of a `ProfilesDictionary` and of the entries of its tables.
final class DictionaryTags {

    /// The dictionary itself, in the request.
    static final int DICTIONARY = 2 << 3 | LENGTH_DELIMITED;

    static final int MAPPINGS = 1 << 3 | LENGTH_DELIMITED;
    static final int LOCATIONS = 2 << 3 | LENGTH_DELIMITED;
    static final int FUNCTIONS = 3 << 3 | LENGTH_DELIMITED;
    static final int LINKS = 4 << 3 | LENGTH_DELIMITED;
    static final int STRINGS = 5 << 3 | LENGTH_DELIMITED;
    static final int ATTRIBUTES = 6 << 3 | LENGTH_DELIMITED;
    static final int STACKS = 7 << 3 | LENGTH_DELIMITED;

    static final int MAPPING_MEMORY_START = 1 << 3 | VARINT;
    static final int MAPPING_MEMORY_LIMIT = 2 << 3 | VARINT;
    static final int MAPPING_FILE_OFFSET = 3 << 3 | VARINT;
    static final int MAPPING_FILENAME = 4 << 3 | VARINT;
    static final int MAPPING_ATTRIBUTE = 5 << 3 | VARINT;
    static final int MAPPING_ATTRIBUTES = 5 << 3 | LENGTH_DELIMITED;

    static final int LOCATION_MAPPING = 1 << 3 | VARINT;
    static final int LOCATION_ADDRESS = 2 << 3 | VARINT;
    static final int LOCATION_LINES = 3 << 3 | LENGTH_DELIMITED;
    static final int LOCATION_ATTRIBUTE = 4 << 3 | VARINT;
    static final int LOCATION_ATTRIBUTES = 4 << 3 | LENGTH_DELIMITED;

    static final int LINE_FUNCTION = 1 << 3 | VARINT;
    static final int LINE_LINE = 2 << 3 | VARINT;
    static final int LINE_COLUMN = 3 << 3 | VARINT;

    static final int FUNCTION_NAME = 1 << 3 | VARINT;
    static final int FUNCTION_SYSTEM_NAME = 2 << 3 | VARINT;
    static final int FUNCTION_FILENAME = 3 << 3 | VARINT;
    static final int FUNCTION_START_LINE = 4 << 3 | VARINT;

    static final int LINK_TRACE_ID = 1 << 3 | LENGTH_DELIMITED;
    static final int LINK_SPAN_ID = 2 << 3 | LENGTH_DELIMITED;

    static final int ATTRIBUTE_KEY = 1 << 3 | VARINT;
    static final int ATTRIBUTE_VALUE = 2 << 3 | LENGTH_DELIMITED;
    static final int ATTRIBUTE_UNIT = 3 << 3 | VARINT;

    static final int STACK_LOCATION = 1 << 3 | VARINT;
    static final int STACK_LOCATIONS = 1 << 3 | LENGTH_DELIMITED;

    private DictionaryTags() {}
}
