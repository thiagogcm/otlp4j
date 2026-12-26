package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.PROFILES;
import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.profiles.v1development.ResourceProfiles;
import io.opentelemetry.proto.profiles.v1development.Sample;
import io.opentelemetry.proto.profiles.v1development.ScopeProfiles;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Proto-backed payload")
class ReceivedRequestPayloadTest {

    private static ReceivedRequestPayload<TracesData> tracePayload() {
        var batch = Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.CLIENT));
        return new ReceivedRequestPayload<>(TRACES.codec(), WireBytes.of(TRACES.toProto(batch).toByteArray()));
    }

    @Test
    @DisplayName("signal, count, size, and bytes answer from the carried proto")
    void answersFromProto() {
        var batch = Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.CLIENT));
        var request = TRACES.toProto(batch);
        var payload = new ReceivedRequestPayload<>(TRACES.codec(), WireBytes.of(request.toByteArray()));

        assertThat(payload.signal()).isEqualTo(Signal.TRACES);
        assertThat(payload.itemCount()).isEqualTo(2L);
        assertThat(ExportRequests.size(payload)).isEqualTo(request.getSerializedSize());
        assertThat(ExportRequests.bytes(payload)).isEqualTo(WireBytes.of(request.toByteArray()));
        assertThat(payload.isDecoded()).isFalse();
    }

    @Test
    @DisplayName("data decodes lazily and withData creates a domain-backed replacement")
    void decodesLazily() throws InvalidProtocolBufferException {
        var payload = tracePayload();
        assertThat(payload.isDecoded()).isFalse();
        assertThat(payload.data().spans()).extracting(Span::name).containsExactly("a", "b");
        assertThat(payload.isDecoded()).isTrue();
        var replacement = Fixtures.traceData(Fixtures.span("c", Span.Kind.CLIENT));
        Payload<TracesData> replaced = payload.withData(replacement);
        assertThat(sent(TRACES, replaced)
                .getResourceSpans(0).getScopeSpans(0).getSpans(0).getName()).isEqualTo("c");
        assertThat(payload.data().spans()).extracting(Span::name).containsExactly("a", "b");
    }

    @Test
    @DisplayName("dropping a resource group re-encodes only the kept group and keeping all keeps the request")
    void droppingAResourceGroupReencodesOnlyTheKeptGroup() throws InvalidProtocolBufferException {
        var batch = new TracesData(List.of(resourceSpans("checkout", "a"), resourceSpans("billing", "b")));
        var request = TRACES.toProto(batch);
        var payload = new ReceivedRequestPayload<>(TRACES.codec(), WireBytes.of(request.toByteArray()));

        var kept = payload.withData(
                Signal.TRACES.filterResources(payload.data(), ReceivedRequestPayloadTest::isBilling));

        var encoded = sent(TRACES, kept);
        assertThat(encoded.getResourceSpansCount()).isEqualTo(1);
        assertThat(encoded.getResourceSpans(0).toByteArray()).isEqualTo(request.getResourceSpans(1).toByteArray());
        assertThat(kept.itemCount()).isEqualTo(1L);
        assertThat(kept.resourceAttributes())
                .containsExactly(payload.resourceAttributes().get(1));

        var all = payload.withData(Signal.TRACES.filterResources(payload.data(), resource -> true));
        assertThat(all).isSameAs(payload);
    }

    @Test
    @DisplayName("dropping a profiles resource group keeps the kept profile and sheds what only the dropped one used")
    void droppingAProfilesResourceGroupPrunesTheDictionary() throws InvalidProtocolBufferException {
        var batch = new ProfilesData(List.of(
                resourceProfiles("checkout", "0102030405060708090a0b0c0d0e0f10", "reserveStock"),
                resourceProfiles("billing", "1112131415161718191a1b1c1d1e1f20", "chargeCard")));
        var request = PROFILES.toProto(batch);
        var payload = new ReceivedRequestPayload<>(PROFILES.codec(), WireBytes.of(request.toByteArray()));

        var kept = payload.withData(
                Signal.PROFILES.filterResources(payload.data(), ReceivedRequestPayloadTest::isBilling));

        var encoded = sent(PROFILES, kept);
        assertThat(encoded.getDictionary().getStringTableList()).contains("chargeCard").doesNotContain("reserveStock");
        assertThat(PROFILES.toDomain(encoded).resourceProfiles())
                .containsExactly(batch.resourceProfiles().get(1));
    }

    @Test
    @DisplayName("a request the domain cannot express surfaces as an undecodable payload, and forwarding it still works")
    void anInvalidRequestIsUndecodable() {
        var request = ExportProfilesServiceRequest.newBuilder()
                .addResourceProfiles(ResourceProfiles.newBuilder().addScopeProfiles(ScopeProfiles.newBuilder()
                        .addProfiles(io.opentelemetry.proto.profiles.v1development.Profile.newBuilder()
                                .addSamples(Sample.newBuilder().setStackIndex(9).addValues(1L)))))
                .build();
        var payload = new ReceivedRequestPayload<>(PROFILES.codec(), WireBytes.of(request.toByteArray()));

        assertThat(payload.itemCount()).isEqualTo(1);
        assertThat(ExportRequests.bytes(payload)).isEqualTo(WireBytes.of(request.toByteArray()));
        assertThatThrownBy(payload::data)
                .isInstanceOf(UndecodablePayloadException.class)
                .hasMessageContaining("profiles")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    private static <T extends SignalData, REQ extends MessageLite> REQ sent(WireMapper<T, REQ> mapper, Payload<T> payload)
            throws InvalidProtocolBufferException {
        return mapper.parser().parseFrom(ExportRequests.bytes(payload).toByteArray());
    }

    private static boolean isBilling(Resource resource) {
        return "billing".equals(resource.attributes().getString("service.name"));
    }

    private static Resource service(String name) {
        return Resource.of(Attributes.builder().put("service.name", name).build());
    }

    private static TracesData.ResourceSpans resourceSpans(String service, String spanName) {
        return new TracesData.ResourceSpans(service(service), service + "-url", List.of(
                new TracesData.ScopeSpans(Fixtures.testScope(), "", List.of(Fixtures.span(spanName, Span.Kind.SERVER)))));
    }

    private static ProfilesData.ResourceProfiles resourceProfiles(String service, String profileId, String function) {
        return new ProfilesData.ResourceProfiles(service(service), "", List.of(new ProfilesData.ScopeProfiles(
                Fixtures.testScope(), "", List.of(Fixtures.profile(profileId, function)))));
    }
}
