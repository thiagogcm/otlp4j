package dev.nthings.otlp4j.model;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/// Samples of one type, collected over a period.
///
/// OTLP sends profiles with references into a dictionary. Here every reference is resolved to its value, so that a
/// profile can be changed, moved or merged on its own.
///
/// The duration and the addresses are unsigned 64-bit numbers, held in a `long`. `attributeUnits` maps an attribute key
/// to its UCUM unit, and drops the units of attributes that the profile does not have.
///
/// Experimental: profiles are still `v1development` in OTLP, so this type may change in any release.
public record Profile(
        ProfileId profileId,
        long epochNanos,
        long durationNanos,
        ValueType sampleType,
        ValueType periodType,
        long period,
        List<Sample> samples,
        Attributes attributes,
        Map<String, String> attributeUnits,
        int droppedAttributesCount,
        String originalPayloadFormat,
        byte[] originalPayload) {

    private static final int MAX_SHARED_UNITS = 64;

    public Profile {
        Objects.requireNonNull(profileId, "profileId");
        Objects.requireNonNull(sampleType, "sampleType");
        Objects.requireNonNull(periodType, "periodType");
        samples = List.copyOf(samples);
        attributeUnits = units(attributes, attributeUnits);
        Objects.requireNonNull(originalPayloadFormat, "originalPayloadFormat");
        originalPayload = originalPayload.clone();
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
                .profileId(profileId)
                .epochNanos(epochNanos)
                .durationNanos(durationNanos)
                .sampleType(sampleType)
                .periodType(periodType)
                .period(period)
                .samples(samples)
                .attributes(attributes)
                .attributeUnits(attributeUnits)
                .droppedAttributesCount(droppedAttributesCount)
                .originalPayloadFormat(originalPayloadFormat)
                .originalPayload(originalPayload);
    }

    /// The profile in the format it was converted from, or an empty array. Each call returns a copy.
    @Override
    public byte[] originalPayload() {
        return originalPayload.clone();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Profile other
                && profileId.equals(other.profileId)
                && epochNanos == other.epochNanos
                && durationNanos == other.durationNanos
                && sampleType.equals(other.sampleType)
                && periodType.equals(other.periodType)
                && period == other.period
                && samples.equals(other.samples)
                && attributes.equals(other.attributes)
                && attributeUnits.equals(other.attributeUnits)
                && droppedAttributesCount == other.droppedAttributesCount
                && originalPayloadFormat.equals(other.originalPayloadFormat)
                && Arrays.equals(originalPayload, other.originalPayload);
    }

    @Override
    public int hashCode() {
        var result = profileId.hashCode();
        result = 31 * result + Long.hashCode(epochNanos);
        result = 31 * result + Long.hashCode(durationNanos);
        result = 31 * result + sampleType.hashCode();
        result = 31 * result + periodType.hashCode();
        result = 31 * result + Long.hashCode(period);
        result = 31 * result + samples.hashCode();
        result = 31 * result + attributes.hashCode();
        result = 31 * result + attributeUnits.hashCode();
        result = 31 * result + droppedAttributesCount;
        result = 31 * result + originalPayloadFormat.hashCode();
        result = 31 * result + Arrays.hashCode(originalPayload);
        return result;
    }

    @Override
    public String toString() {
        return "Profile[profileId=" + profileId
                + ", epochNanos=" + epochNanos
                + ", durationNanos=" + durationNanos
                + ", sampleType=" + sampleType
                + ", periodType=" + periodType
                + ", period=" + period
                + ", samples=" + samples.size()
                + ", attributes=" + attributes
                + ", attributeUnits=" + attributeUnits
                + ", droppedAttributesCount=" + droppedAttributesCount
                + ", originalPayloadFormat=" + originalPayloadFormat
                + ", originalPayload=" + originalPayload.length + " bytes]";
    }

    /// Returns `units` as an immutable map that the records keep without copying, so that the samples of a large
    /// profile can share it.
    ///
    /// `Map.copyOf` makes such a map but has no defense against keys that collide, and the sender chooses the keys.
    /// It is used only for maps too small for collisions to cost much.
    public static Map<String, String> immutableUnits(Map<String, String> units) {
        return units.size() <= MAX_SHARED_UNITS
                ? Map.copyOf(units)
                : Collections.unmodifiableMap(new HashMap<>(units));
    }

    /// Drops the units of missing attributes, so that code that removes an attribute need not look for its unit.
    private static Map<String, String> units(Attributes attributes, Map<String, String> units) {
        Objects.requireNonNull(attributes, "attributes");
        for (var unit : units.entrySet()) {
            if (unit.getValue().isEmpty() || !attributes.contains(unit.getKey())) {
                var kept = new HashMap<>(units);
                kept.values().removeIf(String::isEmpty);
                kept.keySet().retainAll(attributes.keys());
                return immutableUnits(kept);
            }
        }
        return immutableUnits(units);
    }

    /// The type and unit of a measured value, such as `cpu` in `nanoseconds`.
    public record ValueType(String type, String unit) {

        public static final ValueType EMPTY = new ValueType("", "");

        public ValueType {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(unit, "unit");
        }
    }

    /// What was observed in one program context. `values` are measurements of the type [Profile#sampleType], and
    /// `timestamps` are Unix epoch nanoseconds.
    ///
    /// OTLP requires one of the two lists, and the same size when both are present: elements at the same index describe
    /// the same event. Without values, each timestamp counts as one. A builder from [#builder()] enforces this. The
    /// record and [#toBuilder()] do not, so that a malformed sample from another sender does not fail its whole batch.
    public record Sample(
            Stack stack,
            Attributes attributes,
            Map<String, String> attributeUnits,
            Link link,
            List<Long> values,
            List<Long> timestamps) {

        public Sample {
            Objects.requireNonNull(stack, "stack");
            attributeUnits = units(attributes, attributeUnits);
            Objects.requireNonNull(link, "link");
            values = List.copyOf(values);
            timestamps = List.copyOf(timestamps);
        }

        public static Builder builder() {
            return new Builder(true);
        }

        public Builder toBuilder() {
            return new Builder(false)
                    .stack(stack)
                    .attributes(attributes)
                    .attributeUnits(attributeUnits)
                    .link(link)
                    .values(values)
                    .timestamps(timestamps);
        }

        public static final class Builder {

            private final boolean enforceShape;
            private Stack stack = Stack.EMPTY;
            private Attributes attributes = Attributes.empty();
            private Map<String, String> attributeUnits = Map.of();
            private Link link = Link.NONE;
            private final List<Long> values = new ArrayList<>();
            private final List<Long> timestamps = new ArrayList<>();

            private Builder(boolean enforceShape) {
                this.enforceShape = enforceShape;
            }

            public Builder stack(Stack stack) {
                this.stack = stack;
                return this;
            }

            public Builder attributes(Attributes attributes) {
                this.attributes = attributes;
                return this;
            }

            public Builder attributeUnits(Map<String, String> attributeUnits) {
                this.attributeUnits = attributeUnits;
                return this;
            }

            public Builder link(Link link) {
                this.link = link;
                return this;
            }

            public Builder values(List<Long> values) {
                Objects.requireNonNull(values, "values");
                this.values.clear();
                this.values.addAll(values);
                return this;
            }

            public Builder addValue(long value) {
                this.values.add(value);
                return this;
            }

            public Builder timestamps(List<Long> timestamps) {
                Objects.requireNonNull(timestamps, "timestamps");
                this.timestamps.clear();
                this.timestamps.addAll(timestamps);
                return this;
            }

            public Builder addTimestamp(long epochNanos) {
                this.timestamps.add(epochNanos);
                return this;
            }

            public Sample build() {
                if (enforceShape && values.isEmpty() && timestamps.isEmpty()) {
                    throw new IllegalArgumentException("a sample must have values or timestamps");
                }
                if (enforceShape && !values.isEmpty() && !timestamps.isEmpty() && values.size() != timestamps.size()) {
                    throw new IllegalArgumentException(
                            "values.size() (" + values.size() + ") must equal timestamps.size() ("
                                    + timestamps.size() + ") when both are populated");
                }
                return new Sample(stack, attributes, attributeUnits, link, values, timestamps);
            }
        }
    }

    /// A stack trace, from the innermost frame outward.
    public record Stack(List<Location> locations) {

        public static final Stack EMPTY = new Stack(List.of());

        public Stack {
            locations = List.copyOf(locations);
        }
    }

    /// A frame of a [Stack]. `lines` lists inlined functions first, so the last entry is the caller.
    public record Location(
            Mapping mapping,
            long address,
            List<Line> lines,
            Attributes attributes,
            Map<String, String> attributeUnits) {

        public static final Location EMPTY = builder().build();

        public Location {
            Objects.requireNonNull(mapping, "mapping");
            lines = List.copyOf(lines);
            attributeUnits = units(attributes, attributeUnits);
        }

        public static Builder builder() {
            return new Builder();
        }

        public Builder toBuilder() {
            return new Builder()
                    .mapping(mapping)
                    .address(address)
                    .lines(lines)
                    .attributes(attributes)
                    .attributeUnits(attributeUnits);
        }

        public static final class Builder {

            private Mapping mapping = Mapping.EMPTY;
            private long address;
            private final List<Line> lines = new ArrayList<>();
            private Attributes attributes = Attributes.empty();
            private Map<String, String> attributeUnits = Map.of();

            private Builder() {}

            public Builder mapping(Mapping mapping) {
                this.mapping = mapping;
                return this;
            }

            public Builder address(long address) {
                this.address = address;
                return this;
            }

            public Builder lines(List<Line> lines) {
                Objects.requireNonNull(lines, "lines");
                this.lines.clear();
                this.lines.addAll(lines);
                return this;
            }

            public Builder addLine(Line line) {
                this.lines.add(line);
                return this;
            }

            public Builder attributes(Attributes attributes) {
                this.attributes = attributes;
                return this;
            }

            public Builder attributeUnits(Map<String, String> attributeUnits) {
                this.attributeUnits = attributeUnits;
                return this;
            }

            public Location build() {
                return new Location(mapping, address, lines, attributes, attributeUnits);
            }
        }
    }

    /// A position in source code. `line` and `column` start at 1, and 0 means unknown.
    public record Line(Function function, long line, long column) {

        public Line {
            Objects.requireNonNull(function, "function");
        }
    }

    /// A function. `systemName` is the name the system uses, such as a mangled one. `startLine` is 0 when unknown.
    public record Function(String name, String systemName, String filename, long startLine) {

        public static final Function EMPTY = new Function("", "", "", 0L);

        public Function {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(systemName, "systemName");
            Objects.requireNonNull(filename, "filename");
        }
    }

    /// A binary mapped into a range of addresses.
    public record Mapping(
            long memoryStart,
            long memoryLimit,
            long fileOffset,
            String filename,
            Attributes attributes,
            Map<String, String> attributeUnits) {

        public static final Mapping EMPTY = builder().build();

        public Mapping {
            Objects.requireNonNull(filename, "filename");
            attributeUnits = units(attributes, attributeUnits);
        }

        public static Builder builder() {
            return new Builder();
        }

        public Builder toBuilder() {
            return new Builder()
                    .memoryStart(memoryStart)
                    .memoryLimit(memoryLimit)
                    .fileOffset(fileOffset)
                    .filename(filename)
                    .attributes(attributes)
                    .attributeUnits(attributeUnits);
        }

        public static final class Builder {

            private long memoryStart;
            private long memoryLimit;
            private long fileOffset;
            private String filename = "";
            private Attributes attributes = Attributes.empty();
            private Map<String, String> attributeUnits = Map.of();

            private Builder() {}

            public Builder memoryStart(long memoryStart) {
                this.memoryStart = memoryStart;
                return this;
            }

            public Builder memoryLimit(long memoryLimit) {
                this.memoryLimit = memoryLimit;
                return this;
            }

            public Builder fileOffset(long fileOffset) {
                this.fileOffset = fileOffset;
                return this;
            }

            public Builder filename(String filename) {
                this.filename = filename;
                return this;
            }

            public Builder attributes(Attributes attributes) {
                this.attributes = attributes;
                return this;
            }

            public Builder attributeUnits(Map<String, String> attributeUnits) {
                this.attributeUnits = attributeUnits;
                return this;
            }

            public Mapping build() {
                return new Mapping(memoryStart, memoryLimit, fileOffset, filename, attributes, attributeUnits);
            }
        }
    }

    /// The span in which a [Sample] was recorded.
    public record Link(TraceId traceId, SpanId spanId) {

        public static final Link NONE = new Link(TraceId.NONE, SpanId.NONE);

        public Link {
            Objects.requireNonNull(traceId, "traceId");
            Objects.requireNonNull(spanId, "spanId");
        }
    }

    public static final class Builder {

        private ProfileId profileId = ProfileId.NONE;
        private long epochNanos;
        private long durationNanos;
        private ValueType sampleType = ValueType.EMPTY;
        private ValueType periodType = ValueType.EMPTY;
        private long period;
        private final List<Sample> samples = new ArrayList<>();
        private Attributes attributes = Attributes.empty();
        private Map<String, String> attributeUnits = Map.of();
        private int droppedAttributesCount;
        private String originalPayloadFormat = "";
        private byte[] originalPayload = new byte[0];

        private Builder() {}

        public Builder profileId(ProfileId profileId) {
            this.profileId = profileId;
            return this;
        }

        public Builder profileId(String hex) {
            return profileId(ProfileId.of(hex));
        }

        public Builder epochNanos(long epochNanos) {
            this.epochNanos = epochNanos;
            return this;
        }

        public Builder durationNanos(long durationNanos) {
            this.durationNanos = durationNanos;
            return this;
        }

        public Builder sampleType(ValueType sampleType) {
            this.sampleType = sampleType;
            return this;
        }

        public Builder periodType(ValueType periodType) {
            this.periodType = periodType;
            return this;
        }

        public Builder period(long period) {
            this.period = period;
            return this;
        }

        public Builder samples(List<Sample> samples) {
            Objects.requireNonNull(samples, "samples");
            this.samples.clear();
            this.samples.addAll(samples);
            return this;
        }

        public Builder addSample(Sample sample) {
            this.samples.add(sample);
            return this;
        }

        public Builder attributes(Attributes attributes) {
            this.attributes = attributes;
            return this;
        }

        public Builder attributeUnits(Map<String, String> attributeUnits) {
            this.attributeUnits = attributeUnits;
            return this;
        }

        public Builder droppedAttributesCount(int droppedAttributesCount) {
            this.droppedAttributesCount = droppedAttributesCount;
            return this;
        }

        public Builder originalPayloadFormat(String originalPayloadFormat) {
            this.originalPayloadFormat = originalPayloadFormat;
            return this;
        }

        public Builder originalPayload(byte[] originalPayload) {
            this.originalPayload = originalPayload;
            return this;
        }

        public Profile build() {
            return new Profile(
                    profileId,
                    epochNanos,
                    durationNanos,
                    sampleType,
                    periodType,
                    period,
                    samples,
                    attributes,
                    attributeUnits,
                    droppedAttributesCount,
                    originalPayloadFormat,
                    originalPayload);
        }
    }
}
