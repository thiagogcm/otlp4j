package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.Envelope.CHILDREN;
import static dev.nthings.otlp4j.codec.Envelope.OWNER;
import static dev.nthings.otlp4j.codec.Envelope.RESOURCE_ATTRIBUTES;
import static dev.nthings.otlp4j.codec.Envelope.RESOURCE_GROUPS;

import dev.nthings.otlp4j.model.Attributes;
import java.util.ArrayList;
import java.util.List;
import java.util.function.ToLongFunction;

/// Finds out what a request contains without decoding its telemetry.
///
/// The requests of all signals have the same outer shape and the same field numbers in it: resource groups, which
/// contain a resource and scope groups, which contain a scope and the items.
final class RequestScanner {

    private RequestScanner() {}

    /// The number of items, each of which counts as one.
    static long itemCount(WireBytes request) {
        return itemCount(request, in -> {
            in.skip(CHILDREN);
            return 1;
        });
    }

    /// The sum of what `item` returns for each item.
    ///
    /// @param item is to enter and to leave the item, or to skip it
    static long itemCount(WireBytes request, ToLongFunction<WireReader> item) {
        var count = 0L;
        var in = new WireReader(request);
        while (in.find(RESOURCE_GROUPS)) {
            var end = in.enter();
            while (in.find(CHILDREN)) {
                var group = in.enter();
                while (in.find(CHILDREN)) {
                    count += item.applyAsLong(in);
                }
                in.leave(group);
            }
            in.leave(end);
        }
        return count;
    }

    /// The attributes of the resource of each resource group.
    static List<Attributes> resourceAttributes(WireBytes request, StringTable strings) {
        var result = new ArrayList<Attributes>();
        var in = new WireReader(request);
        while (in.find(RESOURCE_GROUPS)) {
            var attributes = Attributes.builder();
            var end = in.enter();
            while (in.find(OWNER)) {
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
}
