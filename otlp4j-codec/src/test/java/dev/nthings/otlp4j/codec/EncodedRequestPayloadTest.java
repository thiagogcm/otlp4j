package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.PROFILES;
import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.profiles.v1development.Profile;
import io.opentelemetry.proto.profiles.v1development.ResourceProfiles;
import io.opentelemetry.proto.profiles.v1development.Sample;
import io.opentelemetry.proto.profiles.v1development.ScopeProfiles;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("Encoded payload")
class EncodedRequestPayloadTest {

    static Stream<Arguments> batchesOfEverySignal() {
        return Stream.of(
                Arguments.of(Signal.TRACES, List.of(
                        Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER)),
                        Fixtures.traceData(Fixtures.span("b", Span.Kind.CLIENT), Fixtures.span("c", Span.Kind.CLIENT)))),
                Arguments.of(Signal.METRICS, List.of(
                        Fixtures.metricsData(Fixtures.metric("requests")),
                        Fixtures.metricsData(Fixtures.metric("errors")))),
                Arguments.of(Signal.LOGS, List.of(
                        Fixtures.logsData(Fixtures.logRecord("started", LogRecord.Severity.INFO)),
                        Fixtures.logsData(Fixtures.logRecord("finished", LogRecord.Severity.INFO)))),
                Arguments.of(Signal.PROFILES, List.of(
                        Fixtures.profilesData(Fixtures.profile("0102030405060708090a0b0c0d0e0f10", "reserveStock")),
                        Fixtures.profilesData(Fixtures.profile("1112131415161718191a1b1c1d1e1f20", "chargeCard")))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("batchesOfEverySignal")
    @DisplayName("merging encoded payloads carries the telemetry of every one, in order")
    <T extends SignalData> void mergesEverySignal(Signal<T> signal, List<T> batches) {
        var payloads = batches.stream().map(batch -> ExportRequests.encoded(Payload.of(batch))).toList();

        var merged = payloads.getFirst().mergedWith(payloads.subList(1, payloads.size()));

        assertThat(merged.data()).isEqualTo(signal.merge(batches));
        assertThat(merged.itemCount()).isEqualTo(payloads.stream().mapToLong(Payload::itemCount).sum());
        // What the queue charges for the merged request is what is sent.
        assertThat(ExportRequests.size(merged)).isEqualTo(ExportRequests.bytes(merged).size());
    }

    @Test
    @DisplayName("merging received requests keeps the fields this version does not model")
    void mergingKeepsUnknownFields() throws InvalidProtocolBufferException {
        var span = Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER));
        var request = TRACES.toProto(span);
        var extended = request.toBuilder().setResourceSpans(0, request.getResourceSpans(0).toBuilder()
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .mergeField(999, UnknownFieldSet.Field.newBuilder().addVarint(42).build())
                        .build())).build();
        var received = ExportRequests.encoded(new ReceivedRequestPayload<>(TRACES.codec(), WireBytes.of(extended.toByteArray())));

        var merged = ExportRequests.encoded(Payload.of(span)).mergedWith(List.of(received));

        assertThat(ExportTraceServiceRequest.parseFrom(ExportRequests.bytes(merged).toByteArray()).getResourceSpansList())
                .containsExactly(request.getResourceSpans(0), extended.getResourceSpans(0));
    }

    @ParameterizedTest(name = "at most {0} bytes")
    @ValueSource(longs = {1, 400, 1_000, 5_000, 1_000_000})
    @DisplayName("splitting cuts between the resource groups and keeps every byte")
    void splitsBetweenResources(long maxBytes) {
        var whole = ExportRequests.encoded(Payload.of(new TracesData(IntStream.range(0, 20)
                .mapToObj(i -> Fixtures.traceData(Fixtures.span("span-" + i, Span.Kind.SERVER)))
                .flatMap(traces -> traces.resourceSpans().stream()).toList())));

        var parts = whole.splitEncoded(maxBytes);

        assertThat(parts).allSatisfy(part -> assertThat(part.data().resourceSpans().size() == 1
                || ExportRequests.size(part) <= maxBytes).isTrue());
        assertThat(parts).hasSizeLessThanOrEqualTo(Math.toIntExact(1 + 2 * ExportRequests.size(whole) / maxBytes));
        assertThat(parts.stream().mapToLong(Payload::itemCount).sum()).isEqualTo(20);
        assertThat(ExportRequests.bytes(parts.getFirst().mergedWith(parts.subList(1, parts.size()))))
                .isEqualTo(ExportRequests.bytes(whole));
    }

    @Test
    @DisplayName("splitting leaves out resource groups without telemetry, and profiles as they share a dictionary")
    void whatSplittingLeaves() {
        var spans = Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER)).resourceSpans().getFirst();
        var empty = new TracesData.ResourceSpans(spans.resource(), "", List.of());
        var traces = ExportRequests.encoded(Payload.of(new TracesData(List.of(spans, empty, spans))));
        assertThat(traces.splitEncoded(1)).extracting(Payload::itemCount).containsExactly(1L, 1L);

        var profile = Fixtures.profilesData(Fixtures.profile("0102030405060708090a0b0c0d0e0f10", "reserveStock"));
        var profiles = ExportRequests.encoded(
                Payload.of(Signal.PROFILES.merge(List.of(profile, profile))));
        assertThat(profiles.splitEncoded(1)).containsExactly(profiles);
    }

    @Test
    @DisplayName("a request the domain cannot express is sent as received but refuses to merge")
    void anUndecodableProfilesRequestDoesNotMerge() {
        var request = ExportProfilesServiceRequest.newBuilder()
                .addResourceProfiles(ResourceProfiles.newBuilder().addScopeProfiles(ScopeProfiles.newBuilder()
                        .addProfiles(Profile.newBuilder()
                                .addSamples(Sample.newBuilder().setStackIndex(9).addValues(1L)))))
                .build();
        Payload<ProfilesData> invalid = ExportRequests.encoded(new ReceivedRequestPayload<>(PROFILES.codec(), WireBytes.of(request.toByteArray())));
        var valid = ExportRequests.encoded(Payload.of(Fixtures.profilesData(
                Fixtures.profile("0102030405060708090a0b0c0d0e0f10", "reserveStock"))));

        assertThat(ExportRequests.bytes(invalid)).isEqualTo(WireBytes.of(request.toByteArray()));
        assertThatThrownBy(() -> valid.mergedWith(List.of(invalid)))
                .isInstanceOf(UndecodablePayloadException.class);
    }
}
