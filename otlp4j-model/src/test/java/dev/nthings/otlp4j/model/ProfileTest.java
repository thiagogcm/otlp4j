package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Profile")
class ProfileTest {

    private static final String ID = "0102030405060708090a0b0c0d0e0f10";

    @DisplayName("a transform can rebuild a sample received in a shape the builder would refuse")
    @Test
    void aReceivedSampleSurvivesACopyingTransform() {
        var received = new Profile.Sample(
                Profile.Stack.EMPTY, Attributes.empty(), Map.of(), Profile.Link.NONE,
                LongValues.of(), LongValues.of());

        var redacted = received.toBuilder().attributes(Attributes.builder().put("env", "prod").build()).build();

        assertThat(redacted.attributes().getString("env")).isEqualTo("prod");
    }

    @DisplayName("removing an attribute takes its unit along")
    @Test
    void aTransformCanDropAnAttributeWithAUnit() {
        var sample = Profile.Sample.builder()
                .attributes(Attributes.builder().put("allocation_size", 128L).put("thread.name", "worker").build())
                .attributeUnits(Map.of("allocation_size", "By"))
                .addValue(1L)
                .build();

        var redacted = sample.toBuilder()
                .attributes(Attributes.builder().put("thread.name", "worker").build())
                .build();

        assertThat(redacted.attributeUnits()).isEmpty();
    }

    @DisplayName("toBuilder reproduces a fully populated profile")
    @Test
    void toBuilderRoundTrips() {
        var function = new Profile.Function("handle", "_Z6handlev", "handler.cc", 40L);
        var mapping = Profile.Mapping.builder()
                .memoryStart(0x1000L)
                .memoryLimit(0x2000L)
                .fileOffset(0x10L)
                .filename("/bin/app")
                .attributes(Attributes.builder().put("size", 1L).build())
                .attributeUnits(Map.of("size", "By"))
                .build();
        var location = Profile.Location.builder()
                .mapping(mapping)
                .address(0x1234L)
                .addLine(new Profile.Line(function, 44L, 9L))
                .attributes(Attributes.builder().put("profile.frame.type", "native").build())
                .build();
        var sample = Profile.Sample.builder()
                .stack(new Profile.Stack(List.of(location)))
                .attributes(Attributes.builder().put("thread.name", "worker").build())
                .link(new Profile.Link(TraceId.of(ID), SpanId.of("0102030405060708")))
                .addValue(7L)
                .addTimestamp(1L)
                .build();
        var profile = Profile.builder()
                .profileId(ID)
                .epochNanos(1L)
                .durationNanos(2L)
                .sampleType(new Profile.ValueType("cpu", "nanoseconds"))
                .periodType(new Profile.ValueType("cpu", "milliseconds"))
                .period(10L)
                .addSample(sample)
                .attributes(Attributes.builder().put("size", 1L).build())
                .attributeUnits(Map.of("size", "By"))
                .droppedAttributesCount(3)
                .originalPayloadFormat("pprof")
                .originalPayload(new byte[] {1})
                .build();

        assertThat(profile.toBuilder().build()).isEqualTo(profile);
        assertThat(sample.toBuilder().build()).isEqualTo(sample);
        assertThat(location.toBuilder().build()).isEqualTo(location);
        assertThat(mapping.toBuilder().build()).isEqualTo(mapping);
    }
}
