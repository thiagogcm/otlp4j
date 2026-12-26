package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/// Finds out what a request contains without decoding its telemetry.
///
/// The requests of all signals have the same outer shape and the same field numbers in it: resource groups, which
/// contain a resource and scope groups, which contain a scope and the items.
final class RequestScanner {

    private static final int RESOURCE_GROUPS = 1 << 3 | WireType.LENGTH_DELIMITED;
    private static final int DICTIONARY = 2 << 3 | WireType.LENGTH_DELIMITED;
    private static final int RESOURCE = 1 << 3 | WireType.LENGTH_DELIMITED;
    private static final int RESOURCE_ATTRIBUTES = 1 << 3 | WireType.LENGTH_DELIMITED;
    private static final int SCOPE_GROUPS = 2 << 3 | WireType.LENGTH_DELIMITED;
    private static final int ITEMS = 2 << 3 | WireType.LENGTH_DELIMITED;

    private static final int GAUGE = 5 << 3 | WireType.LENGTH_DELIMITED;
    private static final int SUM = 7 << 3 | WireType.LENGTH_DELIMITED;
    private static final int HISTOGRAM = 9 << 3 | WireType.LENGTH_DELIMITED;
    private static final int EXPONENTIAL_HISTOGRAM = 10 << 3 | WireType.LENGTH_DELIMITED;
    private static final int SUMMARY = 11 << 3 | WireType.LENGTH_DELIMITED;
    private static final int DATA_POINTS = 1 << 3 | WireType.LENGTH_DELIMITED;

    private static final int STRINGS = 5 << 3 | WireType.LENGTH_DELIMITED;

    private RequestScanner() {}

    /// The number of spans, data points, log records or profiles.
    static long itemCount(WireBytes request, Signal<?> signal) {
        var count = 0L;
        var in = new WireReader(request);
        while (in.find(RESOURCE_GROUPS)) {
            var end = in.enter();
            while (in.find(SCOPE_GROUPS)) {
                count += itemsOfScope(in, signal);
            }
            in.leave(end);
        }
        return count;
    }

    private static long itemsOfScope(WireReader in, Signal<?> signal) {
        var count = 0L;
        var outer = in.enter();
        while (in.find(ITEMS)) {
            if (signal == Signal.METRICS) {
                count += dataPoints(in);
            } else {
                in.skip(ITEMS);
                count++;
            }
        }
        in.leave(outer);
        return count;
    }

    private static long dataPoints(WireReader in) {
        var count = 0L;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                // A metric has data of one kind. When it was sent more, the last one counts.
                case GAUGE, SUM, HISTOGRAM, EXPONENTIAL_HISTOGRAM, SUMMARY -> {
                    count = 0;
                    var metric = in.enter();
                    while (in.find(DATA_POINTS)) {
                        in.skip(DATA_POINTS);
                        count++;
                    }
                    in.leave(metric);
                }
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return count;
    }

    /// The attributes of the resource of each resource group.
    static List<Attributes> resourceAttributes(WireBytes request, Signal<?> signal) {
        var strings = signal == Signal.PROFILES ? new DictionaryStrings(request) : StringTable.NONE;
        var result = new ArrayList<Attributes>();
        var in = new WireReader(request);
        while (in.find(RESOURCE_GROUPS)) {
            var attributes = Attributes.builder();
            var end = in.enter();
            while (in.find(RESOURCE)) {
                var group = in.enter();
                while (in.find(RESOURCE_ATTRIBUTES)) {
                    AttributeReader.attribute(in, strings, attributes);
                }
                in.leave(group);
            }
            in.leave(end);
            result.add(attributes.build());
        }
        return List.copyOf(result);
    }

    /// Cuts a request between its resource groups into requests of at most `maxBytes`, or of a single group. Each is a
    /// copy, so that one that is kept for long does not hold on to all of them.
    static List<WireBytes> split(WireBytes request, long maxBytes) {
        var parts = new ArrayList<WireBytes>();
        var in = new WireReader(request);
        var start = in.position();
        for (var from = start; in.hasMore(); from = in.position()) {
            in.skip(in.tag());
            if (in.position() - start > maxBytes && from > start) {
                parts.add(WireBytes.copyOf(request.array(), start, from));
                start = from;
            }
        }
        parts.add(WireBytes.copyOf(request.array(), start, in.position()));
        return parts;
    }

    /// The string table in the dictionary of a profiles request, which is not looked for until something refers to it.
    /// A reference outside it reads as absent, because a request that is only passed on must not fail for one.
    private static final class DictionaryStrings implements StringTable {

        private final WireBytes request;
        private @Nullable WireTable strings;

        DictionaryStrings(WireBytes request) {
            this.request = request;
        }

        @Override
        public @Nullable String get(int index) {
            var table = strings;
            if (table == null) {
                table = find(request);
                strings = table;
            }
            if (index == 0 && table.size() == 0) {
                return "";
            }
            return index >= 0 && index < table.size() ? table.at(index).string() : null;
        }

        private static WireTable find(WireBytes request) {
            var table = new WireTable(request);
            var in = new WireReader(request);
            while (in.find(DICTIONARY)) {
                var end = in.enter();
                while (in.find(STRINGS)) {
                    table.add(in.position());
                    in.skip(STRINGS);
                }
                in.leave(end);
            }
            return table;
        }
    }
}
