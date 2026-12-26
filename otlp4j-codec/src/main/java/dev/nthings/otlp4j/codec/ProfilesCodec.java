package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.LongValues;
import dev.nthings.otlp4j.model.Profile;
import dev.nthings.otlp4j.model.ProfileId;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.ProfilesData.ResourceProfiles;
import dev.nthings.otlp4j.model.ProfilesData.ScopeProfiles;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/// Decoding resolves every reference into the dictionary of the request, and encoding builds a new dictionary with
/// only what the batch refers to. So a batch keeps its meaning but not its indices.
final class ProfilesCodec implements RequestCodec<ProfilesData> {

    private static final Envelope<ResourceProfiles, ScopeProfiles, Profile> ENVELOPE = new Envelope<>(
            new Envelope.Group<>(
                    ResourceProfiles::new,
                    ResourceProfiles::resource,
                    ResourceProfiles::schemaUrl,
                    ResourceProfiles::scopeProfiles),
            new Envelope.Group<>(
                    ScopeProfiles::new, ScopeProfiles::scope, ScopeProfiles::schemaUrl, ScopeProfiles::profiles));

    private static final int SAMPLE_TYPE = 1 << 3 | LENGTH_DELIMITED;
    private static final int SAMPLES = 2 << 3 | LENGTH_DELIMITED;
    private static final int TIME = 3 << 3 | FIXED64;
    private static final int DURATION = 4 << 3 | VARINT;
    private static final int PERIOD_TYPE = 5 << 3 | LENGTH_DELIMITED;
    private static final int PERIOD = 6 << 3 | VARINT;
    private static final int PROFILE_ID = 7 << 3 | LENGTH_DELIMITED;
    private static final int DROPPED_ATTRIBUTES_COUNT = 8 << 3 | VARINT;
    private static final int ORIGINAL_PAYLOAD_FORMAT = 9 << 3 | LENGTH_DELIMITED;
    private static final int ORIGINAL_PAYLOAD = 10 << 3 | LENGTH_DELIMITED;
    private static final int ATTRIBUTE = 11 << 3 | VARINT;
    private static final int ATTRIBUTES = 11 << 3 | LENGTH_DELIMITED;

    private static final int VALUE_TYPE_TYPE = 1 << 3 | VARINT;
    private static final int VALUE_TYPE_UNIT = 2 << 3 | VARINT;

    private static final int SAMPLE_STACK = 1 << 3 | VARINT;
    private static final int SAMPLE_ATTRIBUTE = 2 << 3 | VARINT;
    private static final int SAMPLE_ATTRIBUTES = 2 << 3 | LENGTH_DELIMITED;
    private static final int SAMPLE_LINK = 3 << 3 | VARINT;
    private static final int SAMPLE_VALUE = 4 << 3 | VARINT;
    private static final int SAMPLE_VALUES = 4 << 3 | LENGTH_DELIMITED;
    private static final int SAMPLE_TIMESTAMP = 5 << 3 | FIXED64;
    private static final int SAMPLE_TIMESTAMPS = 5 << 3 | LENGTH_DELIMITED;

    private final SizeEstimate estimate = new SizeEstimate();

    @Override
    public Signal<ProfilesData> signal() {
        return Signal.PROFILES;
    }

    @Override
    public MessageType type() {
        return OtlpMessages.PROFILES;
    }

    /// The resource groups refer to the dictionary of their own request.
    @Override
    public boolean concatenates() {
        return false;
    }

    @Override
    public ProfilesData decode(WireBytes request) {
        var dictionary = new ProfilesDictionaryReader(request);
        return new ProfilesData(
                ENVELOPE.read(new WireReader(request), dictionary::string, in -> read(in, dictionary)));
    }

    @Override
    public WireBytes encode(ProfilesData batch) {
        var items = batch.itemCount();
        var dictionary = new ProfilesDictionaryWriter();
        var out = new WireWriter(estimate.of(items));
        ENVELOPE.write(
                out, batch.resourceProfiles(), dictionary, (writer, profile) -> write(writer, profile, dictionary));
        // What the dictionary contains is known only now, although its field is the last one.
        var before = out.size();
        if (!batch.resourceProfiles().isEmpty()) {
            dictionary.write(out);
            out.message(DictionaryTags.DICTIONARY, before);
        }
        estimate.learn(items, out.size());
        return out.toWireBytesWithLastPartBehind(before);
    }

    @Override
    public List<Attributes> resourceAttributes(WireBytes request) {
        return RequestScanner.resourceAttributes(request, new DictionaryStrings(request));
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
            while (in.find(DictionaryTags.DICTIONARY)) {
                var end = in.enter();
                while (in.find(DictionaryTags.STRINGS)) {
                    table.add(in, DictionaryTags.STRINGS);
                }
                in.leave(end);
            }
            return table;
        }
    }

    private static Profile read(WireReader in, ProfilesDictionaryReader dictionary) {
        var profileId = ProfileId.NONE;
        var time = 0L;
        var duration = 0L;
        var sampleType = new ValueTypeIndices(0, 0);
        var periodType = sampleType;
        var period = 0L;
        var samples = new ArrayList<Profile.Sample>();
        IntArray attributeIndices = null;
        var droppedAttributesCount = 0;
        var originalPayloadFormat = "";
        byte[] originalPayload = {};
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case PROFILE_ID -> profileId = in.profileId();
                case TIME -> time = in.fixed64();
                case DURATION -> duration = in.varint();
                case SAMPLE_TYPE -> sampleType = ValueTypeIndices.read(in);
                case PERIOD_TYPE -> periodType = ValueTypeIndices.read(in);
                case PERIOD -> period = in.varint();
                case SAMPLES -> samples.add(readSample(in, dictionary));
                case ATTRIBUTE, ATTRIBUTES -> attributeIndices = in.varint32s(tag, attributeIndices);
                case DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                case ORIGINAL_PAYLOAD_FORMAT -> originalPayloadFormat = in.string();
                case ORIGINAL_PAYLOAD -> originalPayload = in.bytes();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        var attributes = dictionary.attributes(attributeIndices);
        return new Profile(
                profileId,
                time,
                duration,
                dictionary.valueType(sampleType.type(), sampleType.unit()),
                dictionary.valueType(periodType.type(), periodType.unit()),
                period,
                samples,
                attributes.attributes(),
                attributes.units(),
                droppedAttributesCount,
                originalPayloadFormat,
                originalPayload);
    }

    /// The message of a [Profile.ValueType].
    private record ValueTypeIndices(int type, int unit) {

        static ValueTypeIndices read(WireReader in) {
            var type = 0;
            var unit = 0;
            var outer = in.enter();
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case VALUE_TYPE_TYPE -> type = in.varint32();
                    case VALUE_TYPE_UNIT -> unit = in.varint32();
                    default -> in.skip(tag);
                }
            }
            in.leave(outer);
            return new ValueTypeIndices(type, unit);
        }
    }

    private static Profile.Sample readSample(WireReader in, ProfilesDictionaryReader dictionary) {
        var stack = 0;
        IntArray attributeIndices = null;
        var link = 0;
        LongValues.Builder values = null;
        LongValues.Builder timestamps = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case SAMPLE_STACK -> stack = in.varint32();
                case SAMPLE_ATTRIBUTE, SAMPLE_ATTRIBUTES -> attributeIndices = in.varint32s(tag, attributeIndices);
                case SAMPLE_LINK -> link = in.varint32();
                case SAMPLE_VALUE, SAMPLE_VALUES -> values = in.varints(tag, values);
                case SAMPLE_TIMESTAMP, SAMPLE_TIMESTAMPS -> timestamps = in.fixed64s(tag, timestamps);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        var attributes = dictionary.attributes(attributeIndices);
        return new Profile.Sample(
                dictionary.stack(stack),
                attributes.attributes(),
                attributes.units(),
                dictionary.link(link),
                values == null ? LongValues.of() : values.build(),
                timestamps == null ? LongValues.of() : timestamps.build());
    }

    private static void write(WireWriter out, Profile profile, ProfilesDictionaryWriter dictionary) {
        dictionary.attributes(out, ATTRIBUTES, profile.attributes(), profile.attributeUnits());
        out.bytes(ORIGINAL_PAYLOAD, profile.originalPayload());
        out.string(ORIGINAL_PAYLOAD_FORMAT, profile.originalPayloadFormat());
        out.uint32(DROPPED_ATTRIBUTES_COUNT, profile.droppedAttributesCount());
        out.profileId(PROFILE_ID, profile.profileId());
        out.varint(PERIOD, profile.period());
        writeValueType(out, PERIOD_TYPE, profile.periodType(), dictionary);
        out.varint(DURATION, profile.durationNanos());
        out.fixed64(TIME, profile.epochNanos());
        for (var i = profile.samples().size() - 1; i >= 0; i--) {
            var before = out.size();
            writeSample(out, profile.samples().get(i), dictionary);
            out.message(SAMPLES, before);
        }
        writeValueType(out, SAMPLE_TYPE, profile.sampleType(), dictionary);
    }

    private static void writeValueType(
            WireWriter out, int tag, Profile.ValueType valueType, ProfilesDictionaryWriter dictionary) {
        if (!valueType.equals(Profile.ValueType.EMPTY)) {
            var before = out.size();
            out.varint(VALUE_TYPE_UNIT, dictionary.of(valueType.unit()));
            out.varint(VALUE_TYPE_TYPE, dictionary.of(valueType.type()));
            out.message(tag, before);
        }
    }

    private static void writeSample(WireWriter out, Profile.Sample sample, ProfilesDictionaryWriter dictionary) {
        out.fixed64s(SAMPLE_TIMESTAMPS, sample.timestamps());
        out.varints(SAMPLE_VALUES, sample.values());
        out.varint(SAMPLE_LINK, dictionary.link(sample.link()));
        dictionary.attributes(out, SAMPLE_ATTRIBUTES, sample.attributes(), sample.attributeUnits());
        out.varint(SAMPLE_STACK, dictionary.stack(sample.stack()));
    }
}
