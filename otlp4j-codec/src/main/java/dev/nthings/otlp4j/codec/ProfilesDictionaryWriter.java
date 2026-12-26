package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Profile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

/// Builds the `ProfilesDictionary` of one encoded batch from the values its profiles hold.
///
/// Tables hold exactly what the batch refers to, once each, in the order in which the writer comes
/// across it, so a batch encodes to the same bytes every time. Every table starts with the zero value the
/// proto requires, and a value that encodes like that entry, such as [Profile.Link#NONE], is a reference to it.
///
/// Telemetry that came from a sender decides what is deduplicated here, so nothing may degrade with
/// its content. Values are never hashed: an entry refers to its children by index, which bounds its
/// encoded form, and that form is compared in a tree.
final class ProfilesDictionaryWriter implements StringIndex {

    private static final byte[] NOTHING = {};

    /// The proto recommends this over an empty link for codecs that insist on id lengths.
    private static final byte[] ZERO_LINK = zeroLink();

    /// The indices of the attributes that decoding shares between everything that has the same ones.
    private record IndexedAttributes(Map<String, String> units, int[] indices) {}

    private final List<String> strings = new ArrayList<>();
    private final Map<String, Integer> stringIndices = new HashMap<>();
    private final Table<Profile.Stack> stacks = new Table<>(NOTHING, this::stackEntry);
    private final Table<Profile.Location> locations = new Table<>(NOTHING, this::locationEntry);
    private final Table<Profile.Mapping> mappings = new Table<>(NOTHING, this::mappingEntry);
    private final Table<Profile.Function> functions = new Table<>(NOTHING, this::functionEntry);
    private final Table<Profile.Link> links = new Table<>(ZERO_LINK, this::linkEntry);
    /// Attribute values by the id an attribute table entry is keyed on; never a dictionary table.
    private final Table<AttributeValue> attributeValues = new Table<>(NOTHING, this::attributeValueEntry);
    private final List<int[]> attributes = new ArrayList<>();
    private final Map<int[], Integer> attributeIndices = new TreeMap<>(Arrays::compare);
    private final Map<Attributes, IndexedAttributes> attributeSets = new IdentityHashMap<>();

    /// Where entries are encoded. An entry may be begun while another one that refers to it is not finished: it is
    /// written in front of that and then taken away.
    private final WireWriter entry = new WireWriter(1024);

    ProfilesDictionaryWriter() {
        of("");
        attributes.add(new int[3]);
    }

    /// The index of a string, which is added when it is not there.
    @Override
    public int of(String string) {
        var index = stringIndices.get(string);
        if (index == null) {
            index = strings.size();
            stringIndices.put(string, index);
            strings.add(string);
        }
        return index;
    }

    int stack(Profile.Stack stack) {
        return stacks.index(stack);
    }

    int link(Profile.Link link) {
        return link.equals(Profile.Link.NONE) ? 0 : links.index(link);
    }

    /// Writes the attribute table indices of attributes as a repeated field.
    void attributes(WireWriter out, int tag, Attributes values, Map<String, String> units) {
        if (values.isEmpty()) {
            return;
        }
        var known = attributeSets.get(values);
        if (known == null || known.units() != units) {
            known = new IndexedAttributes(units, attributes(values, units));
            attributeSets.put(values, known);
        }
        var before = out.size();
        for (var i = known.indices().length - 1; i >= 0; i--) {
            out.varint(known.indices()[i]);
        }
        out.message(tag, before);
    }

    private int[] attributes(Attributes values, Map<String, String> units) {
        var indices = new int[values.size()];
        for (var i = 0; i < indices.length; i++) {
            var key = values.key(i);
            indices[i] = attribute(key, values.value(i), units.getOrDefault(key, ""));
        }
        return indices;
    }

    private int attribute(String key, AttributeValue value, String unit) {
        var attribute = new int[] {of(key), attributeValues.index(value), of(unit)};
        return attributeIndices.computeIfAbsent(attribute, unseen -> {
            attributes.add(unseen);
            return attributes.size() - 1;
        });
    }

    /// Writes the fields of the dictionary. It must not be used any more.
    void write(WireWriter out) {
        write(out, DictionaryTags.STACKS, stacks);
        for (var i = attributes.size() - 1; i >= 0; i--) {
            var before = out.size();
            // The first one stands for no attribute, so it has no value.
            if (i > 0) {
                var attribute = attributes.get(i);
                out.varint(DictionaryTags.ATTRIBUTE_UNIT, attribute[2]);
                out.putBytes(DictionaryTags.ATTRIBUTE_VALUE, attributeValues.entries.get(attribute[1]));
                out.varint(DictionaryTags.ATTRIBUTE_KEY, attribute[0]);
            }
            out.message(DictionaryTags.ATTRIBUTES, before);
        }
        for (var i = strings.size() - 1; i >= 0; i--) {
            out.putString(DictionaryTags.STRINGS, strings.get(i));
        }
        write(out, DictionaryTags.LINKS, links);
        write(out, DictionaryTags.FUNCTIONS, functions);
        write(out, DictionaryTags.LOCATIONS, locations);
        write(out, DictionaryTags.MAPPINGS, mappings);
    }

    private static void write(WireWriter out, int tag, Table<?> table) {
        for (var i = table.entries.size() - 1; i >= 0; i--) {
            out.putBytes(tag, table.entries.get(i));
        }
    }

    private void stackEntry(Profile.Stack stack) {
        if (!stack.locations().isEmpty()) {
            var before = entry.size();
            for (var i = stack.locations().size() - 1; i >= 0; i--) {
                entry.varint(locations.index(stack.locations().get(i)));
            }
            entry.message(DictionaryTags.STACK_LOCATIONS, before);
        }
    }

    private void locationEntry(Profile.Location location) {
        attributes(entry, DictionaryTags.LOCATION_ATTRIBUTES, location.attributes(), location.attributeUnits());
        for (var i = location.lines().size() - 1; i >= 0; i--) {
            var line = location.lines().get(i);
            var before = entry.size();
            entry.varint(DictionaryTags.LINE_COLUMN, line.column());
            entry.varint(DictionaryTags.LINE_LINE, line.line());
            entry.varint(DictionaryTags.LINE_FUNCTION, functions.index(line.function()));
            entry.message(DictionaryTags.LOCATION_LINES, before);
        }
        entry.varint(DictionaryTags.LOCATION_ADDRESS, location.address());
        entry.varint(DictionaryTags.LOCATION_MAPPING, mappings.index(location.mapping()));
    }

    private void mappingEntry(Profile.Mapping mapping) {
        attributes(entry, DictionaryTags.MAPPING_ATTRIBUTES, mapping.attributes(), mapping.attributeUnits());
        entry.varint(DictionaryTags.MAPPING_FILENAME, of(mapping.filename()));
        entry.varint(DictionaryTags.MAPPING_FILE_OFFSET, mapping.fileOffset());
        entry.varint(DictionaryTags.MAPPING_MEMORY_LIMIT, mapping.memoryLimit());
        entry.varint(DictionaryTags.MAPPING_MEMORY_START, mapping.memoryStart());
    }

    private void functionEntry(Profile.Function function) {
        entry.varint(DictionaryTags.FUNCTION_START_LINE, function.startLine());
        entry.varint(DictionaryTags.FUNCTION_FILENAME, of(function.filename()));
        entry.varint(DictionaryTags.FUNCTION_SYSTEM_NAME, of(function.systemName()));
        entry.varint(DictionaryTags.FUNCTION_NAME, of(function.name()));
    }

    private void linkEntry(Profile.Link link) {
        entry.spanId(DictionaryTags.LINK_SPAN_ID, link.spanId());
        entry.traceId(DictionaryTags.LINK_TRACE_ID, link.traceId());
    }

    private static byte[] zeroLink() {
        var link = new WireWriter(2 * (2 + 16));
        link.putBytes(DictionaryTags.LINK_SPAN_ID, new byte[8]);
        link.putBytes(DictionaryTags.LINK_TRACE_ID, new byte[16]);
        return link.take(0);
    }

    private void attributeValueEntry(AttributeValue value) {
        AttributeWriter.content(entry, value, StringIndex.NONE);
    }

    /// One table's encoded entries, each unique, starting with its zero value. Identity answers first,
    /// because decoding shares an entry across every sample that repeats it and encoding that entry again would
    /// serve no purpose.
    private final class Table<V> {

        private final List<byte[]> entries = new ArrayList<>();
        private final Map<V, Integer> byIdentity = new IdentityHashMap<>();
        private final Map<byte[], Integer> byEntry = new TreeMap<>(Arrays::compareUnsigned);
        private final Consumer<V> fields;

        /// @param fields writes the fields of an entry to [#entry]
        private Table(byte[] zero, Consumer<V> fields) {
            this.fields = fields;
            index(zero);
        }

        private int index(V value) {
            var index = byIdentity.get(value);
            if (index == null) {
                var before = entry.size();
                fields.accept(value);
                index = index(entry.take(before));
                byIdentity.put(value, index);
            }
            return index;
        }

        private int index(byte[] encoded) {
            return byEntry.computeIfAbsent(encoded, unseen -> {
                entries.add(unseen);
                return entries.size() - 1;
            });
        }
    }
}
