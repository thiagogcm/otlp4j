package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Profile;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/// Resolves the references of one profiles request against its `ProfilesDictionary`, so the domain
/// holds values rather than indices.
///
/// A reference outside its table fails with [IllegalArgumentException], because dropping it would
/// change what the profile says. The exception is index 0 of an absent table, which a request without
/// a dictionary uses to mean "not set" and which resolves to the zero value. Every other index 0 reads
/// the table's first entry like any index does: the proto requires that entry to be the zero value, and
/// a producer that broke the rule keeps its data.
///
/// Each entry is read once, when first referenced, and is then shared, so decoding allocates in
/// proportion to the request however many references repeat an entry. A malformed entry nothing refers
/// to is harmless. Encoding does not share an attribute table value's strings, so those are bounded
/// here; see [#INLINE_EXPANSION].
final class ProfilesDictionaryReader {

    /// How many times the size of its dictionary a request's attribute table values may grow to by
    /// referring to the string table. Consumers read those values inline, so encoding writes each
    /// reference out in full, and without a limit one large string referenced many times would turn a
    /// small request into a huge one. No producer known to use such references is near the limit.
    private static final int INLINE_EXPANSION = 4;

    /// The growth every request may have, which keeps the ratio from refusing a small dictionary.
    private static final long INLINE_FLOOR_BYTES = 64 * 1024;

    /// The attributes a list of attribute indices resolves to, with the units of those that have one.
    record AttributeSet(Attributes attributes, Map<String, String> units) {
        private static final AttributeSet EMPTY = new AttributeSet(Attributes.empty(), Map.of());
    }

    /// One attribute table entry. The unit is empty when the attribute has none.
    private record Attribute(String key, AttributeValue value, String unit) {
        private static final Attribute NULL = new Attribute("", AttributeValue.empty(), "");
    }

    private final Table<Profile.Stack> stacks;
    private final Table<Profile.Location> locations;
    private final Table<Profile.Mapping> mappings;
    private final Table<Profile.Function> functions;
    private final Table<Profile.Link> links;
    private final Table<Attribute> attributes;
    private final Table<String> strings;
    // A sender chooses these keys, so a hash map could be made to degrade to a linear scan.
    private final Map<int[], AttributeSet> attributeSets = new TreeMap<>(Arrays::compare);
    private final long inlineLimit;
    private long inlined;

    ProfilesDictionaryReader(WireBytes request) {
        var stackEntries = new WireTable(request);
        var locationEntries = new WireTable(request);
        var mappingEntries = new WireTable(request);
        var functionEntries = new WireTable(request);
        var linkEntries = new WireTable(request);
        var attributeEntries = new WireTable(request);
        var stringEntries = new WireTable(request);
        var size = 0L;
        var in = new WireReader(request);
        while (in.find(DictionaryTags.DICTIONARY)) {
            var outer = in.enter();
            size += in.remaining();
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case DictionaryTags.STACKS -> stackEntries.add(in, tag);
                    case DictionaryTags.LOCATIONS -> locationEntries.add(in, tag);
                    case DictionaryTags.MAPPINGS -> mappingEntries.add(in, tag);
                    case DictionaryTags.FUNCTIONS -> functionEntries.add(in, tag);
                    case DictionaryTags.LINKS -> linkEntries.add(in, tag);
                    case DictionaryTags.ATTRIBUTES -> attributeEntries.add(in, tag);
                    case DictionaryTags.STRINGS -> stringEntries.add(in, tag);
                    default -> in.skip(tag);
                }
            }
            in.leave(outer);
        }
        this.stacks = new Table<>("stack", Profile.Stack.EMPTY, stackEntries, this::readStack);
        this.locations = new Table<>("location", Profile.Location.EMPTY, locationEntries, this::readLocation);
        this.mappings = new Table<>("mapping", Profile.Mapping.EMPTY, mappingEntries, this::readMapping);
        this.functions = new Table<>("function", Profile.Function.EMPTY, functionEntries, this::readFunction);
        this.links = new Table<>("link", Profile.Link.NONE, linkEntries, ProfilesDictionaryReader::readLink);
        this.attributes = new Table<>("attribute", Attribute.NULL, attributeEntries, this::readAttribute);
        this.strings = new Table<>("string", "", stringEntries, WireReader::string);
        this.inlineLimit = Math.max(INLINE_FLOOR_BYTES, INLINE_EXPANSION * size);
    }

    Profile.Stack stack(int index) {
        return stacks.get(index);
    }

    Profile.Link link(int index) {
        return links.get(index);
    }

    /// The string at `index`, which is also how attribute references to the string table resolve.
    String string(int index) {
        return strings.get(index);
    }

    Profile.ValueType valueType(int type, int unit) {
        var name = string(type);
        var unitName = string(unit);
        return name.isEmpty() && unitName.isEmpty()
                ? Profile.ValueType.EMPTY
                : new Profile.ValueType(name, unitName);
    }

    /// The attributes `indices` refer to. Repeated lists share one result, and references to the zero
    /// entry are skipped. Keys are unique on a valid request; the last of several duplicates wins.
    AttributeSet attributes(@Nullable IntArray indices) {
        return indices == null || indices.size() == 0
                ? AttributeSet.EMPTY
                : attributeSets.computeIfAbsent(indices.toArray(), this::attributes);
    }

    private AttributeSet attributes(int[] indices) {
        var values = Attributes.builder();
        var units = new HashMap<String, String>();
        for (var index : indices) {
            var attribute = attributes.get(index);
            if (attribute != Attribute.NULL) {
                values.put(attribute.key(), attribute.value());
                units.put(attribute.key(), attribute.unit());
            }
        }
        units.values().removeIf(String::isEmpty);
        return new AttributeSet(values.build(), Profile.immutableUnits(units));
    }

    private Attribute readAttribute(WireReader in) {
        var key = 0;
        var value = AttributeValue.empty();
        var unit = 0;
        // Only an entry in which nothing is set is the one that stands for no attribute.
        var isSet = false;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.ATTRIBUTE_KEY -> key = in.varint32();
                case DictionaryTags.ATTRIBUTE_VALUE -> {
                    value = AttributeReader.value(in, this::inlinedString);
                    isSet = true;
                }
                case DictionaryTags.ATTRIBUTE_UNIT -> unit = in.varint32();
                default -> {
                    in.skip(tag);
                    isSet = true;
                }
            }
        }
        in.leave(outer);
        return isSet || key != 0 || unit != 0 ? new Attribute(string(key), value, string(unit)) : Attribute.NULL;
    }

    private String inlinedString(int index) {
        var string = string(index);
        if (!string.isEmpty()) {
            inlined += strings.size(index);
        }
        if (inlined > inlineLimit) {
            throw new IllegalArgumentException(
                    "profile attribute values expand past " + inlineLimit + " bytes of inlined strings");
        }
        return string;
    }

    private Profile.Stack readStack(WireReader in) {
        IntArray indices = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.STACK_LOCATION, DictionaryTags.STACK_LOCATIONS ->
                    indices = in.varint32s(tag, indices);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        if (indices == null) {
            return Profile.Stack.EMPTY;
        }
        var frames = new ArrayList<Profile.Location>(indices.size());
        for (var i = 0; i < indices.size(); i++) {
            frames.add(locations.get(indices.get(i)));
        }
        return new Profile.Stack(frames);
    }

    private Profile.Location readLocation(WireReader in) {
        var mapping = 0;
        var address = 0L;
        var lines = new ArrayList<Profile.Line>();
        IntArray attributeIndices = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.LOCATION_MAPPING -> mapping = in.varint32();
                case DictionaryTags.LOCATION_ADDRESS -> address = in.varint();
                case DictionaryTags.LOCATION_LINES -> lines.add(readLine(in));
                case DictionaryTags.LOCATION_ATTRIBUTE, DictionaryTags.LOCATION_ATTRIBUTES ->
                    attributeIndices = in.varint32s(tag, attributeIndices);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        var attributeSet = attributes(attributeIndices);
        return new Profile.Location(
                mappings.get(mapping), address, lines, attributeSet.attributes(), attributeSet.units());
    }

    private Profile.Line readLine(WireReader in) {
        var function = 0;
        var line = 0L;
        var column = 0L;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.LINE_FUNCTION -> function = in.varint32();
                case DictionaryTags.LINE_LINE -> line = in.varint();
                case DictionaryTags.LINE_COLUMN -> column = in.varint();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new Profile.Line(functions.get(function), line, column);
    }

    private Profile.Mapping readMapping(WireReader in) {
        var memoryStart = 0L;
        var memoryLimit = 0L;
        var fileOffset = 0L;
        var filename = 0;
        IntArray attributeIndices = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.MAPPING_MEMORY_START -> memoryStart = in.varint();
                case DictionaryTags.MAPPING_MEMORY_LIMIT -> memoryLimit = in.varint();
                case DictionaryTags.MAPPING_FILE_OFFSET -> fileOffset = in.varint();
                case DictionaryTags.MAPPING_FILENAME -> filename = in.varint32();
                case DictionaryTags.MAPPING_ATTRIBUTE, DictionaryTags.MAPPING_ATTRIBUTES ->
                    attributeIndices = in.varint32s(tag, attributeIndices);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        var attributeSet = attributes(attributeIndices);
        return new Profile.Mapping(
                memoryStart, memoryLimit, fileOffset, string(filename),
                attributeSet.attributes(), attributeSet.units());
    }

    private Profile.Function readFunction(WireReader in) {
        var name = 0;
        var systemName = 0;
        var filename = 0;
        var startLine = 0L;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.FUNCTION_NAME -> name = in.varint32();
                case DictionaryTags.FUNCTION_SYSTEM_NAME -> systemName = in.varint32();
                case DictionaryTags.FUNCTION_FILENAME -> filename = in.varint32();
                case DictionaryTags.FUNCTION_START_LINE -> startLine = in.varint();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new Profile.Function(string(name), string(systemName), string(filename), startLine);
    }

    private static Profile.Link readLink(WireReader in) {
        var traceId = TraceId.NONE;
        var spanId = SpanId.NONE;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DictionaryTags.LINK_TRACE_ID -> traceId = in.traceId();
                case DictionaryTags.LINK_SPAN_ID -> spanId = in.spanId();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        // An entry with ids of zeros equals the one that stands for no link, as the proto recommends for link_table[0].
        return new Profile.Link(traceId, spanId);
    }

    /// A table of the dictionary. Reading an entry never needs another one of the same table.
    private static final class Table<V> {

        private final String name;
        private final V zero;
        private final WireTable entries;
        private final Function<WireReader, V> read;
        private final Object[] values;

        Table(String name, V zero, WireTable entries, Function<WireReader, V> read) {
            this.name = name;
            this.zero = zero;
            this.entries = entries;
            this.read = read;
            this.values = new Object[entries.size()];
        }

        V get(int index) {
            if (index == 0 && values.length == 0) {
                return zero;
            }
            if (index < 0 || index >= values.length) {
                throw new IllegalArgumentException("profile " + name + " reference " + index
                        + " is outside a table of " + values.length + " entries");
            }
            @SuppressWarnings("unchecked") // Only what was read here is in there.
            var value = (V) values[index];
            if (value == null) {
                value = read.apply(entries.at(index));
                values[index] = value;
            }
            return value;
        }

        /// How many bytes an entry takes.
        int size(int index) {
            var in = entries.at(index);
            in.enter();
            return in.remaining();
        }
    }
}
