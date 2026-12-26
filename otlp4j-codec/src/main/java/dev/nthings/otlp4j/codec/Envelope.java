package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Function;

/// What the requests of all signals have in common: groups of what one resource produced, which contain groups of what
/// one scope produced, which contain the items. The fields have the same numbers for every signal.
///
/// @param <R> a resource group
/// @param <S> a scope group
/// @param <I> an item
record Envelope<R, S, I>(Group<Resource, S, R> resources, Group<InstrumentationScope, I, S> scopes) {

    static final int RESOURCE_GROUPS = 1 << 3 | LENGTH_DELIMITED;

    /// What the children of a group have in common: its resource or its scope.
    static final int OWNER = 1 << 3 | LENGTH_DELIMITED;
    static final int CHILDREN = 2 << 3 | LENGTH_DELIMITED;
    private static final int SCHEMA_URL = 3 << 3 | LENGTH_DELIMITED;

    static final int RESOURCE_ATTRIBUTES = 1 << 3 | LENGTH_DELIMITED;
    private static final int RESOURCE_DROPPED_ATTRIBUTES_COUNT = 2 << 3 | VARINT;

    private static final int SCOPE_NAME = 1 << 3 | LENGTH_DELIMITED;
    private static final int SCOPE_VERSION = 2 << 3 | LENGTH_DELIMITED;
    private static final int SCOPE_ATTRIBUTES = 3 << 3 | LENGTH_DELIMITED;
    private static final int SCOPE_DROPPED_ATTRIBUTES_COUNT = 4 << 3 | VARINT;

    /// The groups of one level, as the model has them.
    ///
    /// @param <O> what the children of a group have in common
    /// @param <C> a child of a group
    /// @param <G> a group
    record Group<O, C, G>(
            Factory<O, C, G> factory,
            Function<G, O> owner,
            Function<G, String> schemaUrl,
            Function<G, List<C>> children) {

        @FunctionalInterface
        interface Factory<O, C, G> {
            G create(O owner, String schemaUrl, List<C> children);
        }

        private G read(WireReader in, O absent, Function<WireReader, O> owner, Function<WireReader, C> child) {
            var groupOwner = absent;
            var schemaUrl = "";
            var children = new ArrayList<C>();
            var outer = in.enter();
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case OWNER -> groupOwner = owner.apply(in);
                    case CHILDREN -> children.add(child.apply(in));
                    case SCHEMA_URL -> schemaUrl = in.string();
                    default -> in.skip(tag);
                }
            }
            in.leave(outer);
            return factory.create(groupOwner, schemaUrl, children);
        }

        private void write(WireWriter out, G group, BiConsumer<WireWriter, O> owner, BiConsumer<WireWriter, C> child) {
            out.string(SCHEMA_URL, schemaUrl.apply(group));
            var all = children.apply(group);
            for (var i = all.size() - 1; i >= 0; i--) {
                var before = out.size();
                child.accept(out, all.get(i));
                out.message(CHILDREN, before);
            }
            var before = out.size();
            owner.accept(out, this.owner.apply(group));
            out.message(OWNER, before);
        }
    }

    /// Reads all resource groups of a request.
    ///
    /// @param item reads an item, which `in` is to enter and to leave
    List<R> read(WireReader in, StringTable strings, Function<WireReader, I> item) {
        var groups = new ArrayList<R>();
        while (in.find(RESOURCE_GROUPS)) {
            groups.add(resources.read(
                    in, Resource.EMPTY, reader -> resource(reader, strings),
                    group -> scopes.read(group, InstrumentationScope.EMPTY, reader -> scope(reader, strings), item)));
        }
        return groups;
    }

    /// Writes all resource groups of a request.
    ///
    /// @param item writes the fields of an item
    void write(WireWriter out, List<R> groups, StringIndex strings, BiConsumer<WireWriter, I> item) {
        for (var i = groups.size() - 1; i >= 0; i--) {
            var before = out.size();
            resources.write(
                    out, groups.get(i), (writer, resource) -> resource(writer, resource, strings),
                    (group, children) -> scopes.write(
                            group, children, (writer, scope) -> scope(writer, scope, strings), item));
            out.message(RESOURCE_GROUPS, before);
        }
    }

    private static Resource resource(WireReader in, StringTable strings) {
        var attributes = Attributes.builder();
        var droppedAttributesCount = 0;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case RESOURCE_ATTRIBUTES -> AttributeReader.attribute(in, strings, attributes);
                case RESOURCE_DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new Resource(attributes.build(), droppedAttributesCount);
    }

    private static void resource(WireWriter out, Resource resource, StringIndex strings) {
        out.uint32(RESOURCE_DROPPED_ATTRIBUTES_COUNT, resource.droppedAttributesCount());
        AttributeWriter.attributes(out, RESOURCE_ATTRIBUTES, resource.attributes(), strings);
    }

    private static InstrumentationScope scope(WireReader in, StringTable strings) {
        var name = "";
        var version = "";
        var attributes = Attributes.builder();
        var droppedAttributesCount = 0;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case SCOPE_NAME -> name = in.string();
                case SCOPE_VERSION -> version = in.string();
                case SCOPE_ATTRIBUTES -> AttributeReader.attribute(in, strings, attributes);
                case SCOPE_DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new InstrumentationScope(name, version, attributes.build(), droppedAttributesCount);
    }

    private static void scope(WireWriter out, InstrumentationScope scope, StringIndex strings) {
        out.uint32(SCOPE_DROPPED_ATTRIBUTES_COUNT, scope.droppedAttributesCount());
        AttributeWriter.attributes(out, SCOPE_ATTRIBUTES, scope.attributes(), strings);
        out.string(SCOPE_VERSION, scope.version());
        out.string(SCOPE_NAME, scope.name());
    }
}
