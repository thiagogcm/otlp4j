package dev.nthings.otlp4j.components.routing;

import static dev.nthings.otlp4j.components.support.TestPayloads.traces;
import static dev.nthings.otlp4j.components.support.TestPayloads.withHeader;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.components.support.MaterialisationTrackingPayload;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class ResourceFilterTest {

    private static final ConsumeContext CTX = ConsumeContext.defaults();
    private static final String DROPPED = "otlp4j.processor.dropped.items";

    private final List<Payload<TracesData>> forwarded = new ArrayList<>();
    private final RecordingGatewayMetrics metrics = new RecordingGatewayMetrics();

    @Test
    void keepsAPayloadWhoseOnlyResourceMatches() throws Exception {
        assertThat(filter(ResourceFilter.keep(service("checkout"))).consume(CTX, traces(1)))
                .isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(forwarded).hasSize(1);
        assertThat(metrics.counterValue(DROPPED)).isZero();
    }

    @Test
    void aPayloadDroppedAsAWholeIsAcceptedAndCounted() throws Exception {
        assertThat(filter(ResourceFilter.drop(service("checkout"))).consume(CTX, traces(2)))
                .isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(forwarded).isEmpty();
        assertThat(metrics.counterValue(DROPPED)).isEqualTo(2);
    }

    @Test
    void keepsOnlyTheMatchingResourceGroupsOfAMixedPayload() throws Exception {
        filter(ResourceFilter.keep(service("billing"))).consume(CTX, mixed());

        assertThat(forwarded).singleElement().satisfies(payload -> {
            assertThat(spanNames(payload)).containsExactly("c");
            assertThat(payload.itemCount()).isEqualTo(1);
            assertThat(payload.resourceAttributes()).containsExactly(Attributes.of("service.name", "billing"));
        });
        assertThat(metrics.counterValue(DROPPED)).isEqualTo(2);
    }

    @Test
    void dropsOnlyTheMatchingResourceGroupsOfAMixedPayload() throws Exception {
        filter(ResourceFilter.drop(service("billing"))).consume(CTX, mixed());

        assertThat(forwarded).singleElement().satisfies(payload ->
                assertThat(spanNames(payload)).containsExactly("a", "b"));
    }

    @Test
    void aPayloadThatIsKeptOrDroppedAsAWholeIsNotDecoded() throws Exception {
        var payload = new MaterialisationTrackingPayload<>(mixed());

        filter(ResourceFilter.keep(Match.resourceAttributeRegex("service.name", "checkout|billing")))
                .consume(CTX, payload);
        assertThat(forwarded).containsExactly(payload);

        filter(ResourceFilter.keep(service("payments"))).consume(CTX, payload);
        assertThat(forwarded).hasSize(1);
        assertThat(payload.domainRequested()).isFalse();
    }

    @Test
    void aHeaderConditionHoldsForEveryResourceGroup() throws Exception {
        var filter = filter(ResourceFilter.keep(service("billing").and(Match.header("x-tenant", "acme"))));

        filter.consume(withHeader("x-tenant", "other"), mixed());
        assertThat(forwarded).isEmpty();

        filter.consume(withHeader("x-tenant", "acme"), mixed());
        assertThat(forwarded).singleElement().satisfies(payload ->
                assertThat(spanNames(payload)).containsExactly("c"));
    }

    @Test
    void aPayloadWithoutResourceGroupsSatisfiesNoResourceCondition() throws Exception {
        var empty = Payload.of(new TracesData(List.of()));

        filter(ResourceFilter.keep(service("checkout"))).consume(CTX, empty);
        assertThat(forwarded).isEmpty();

        filter(ResourceFilter.drop(service("checkout"))).consume(CTX, empty);
        assertThat(forwarded).containsExactly(empty);
    }

    @Test
    void filtersProfiles() throws Exception {
        var checkout = profiles("checkout", "0102030405060708090a0b0c0d0e0f10");
        var billing = profiles("billing", "1112131415161718191a1b1c1d1e1f20");
        var kept = new ArrayList<ProfilesData>();
        var filter = filter(ResourceFilter.keep(service("billing")), Signal.PROFILES, (_, payload) -> {
            kept.add(payload.data());
            return DeliveryResult.accepted();
        });

        filter.consume(CTX, Payload.of(new ProfilesData(List.of(checkout, billing))));

        assertThat(kept).containsExactly(new ProfilesData(List.of(billing)));
    }

    private Processor<TracesData> filter(ResourceFilter factory) {
        return filter(factory, Signal.TRACES, (_, payload) -> {
            forwarded.add(payload);
            return DeliveryResult.accepted();
        });
    }

    /// Places the filter in a pipeline of `signal`, as a gateway does.
    @SuppressWarnings("unchecked")
    private <T extends SignalData> Processor<T> filter(
            ProcessorFactory<? super T> factory, Signal<T> signal, Downstream<T> next) {
        return ((ProcessorFactory<T>) factory).create(
                ComponentContext.of("filter").withMetrics(metrics), signal, next);
    }

    private static Match service(String name) {
        return Match.resourceAttribute("service.name", name);
    }

    private static List<String> spanNames(Payload<TracesData> payload) {
        return payload.data().spans().stream().map(Span::name).toList();
    }

    /// One payload holding a `checkout` resource with spans `a` and `b`, then a `billing` resource with span `c`.
    private static Payload<TracesData> mixed() {
        return Payload.of(new TracesData(List.of(group("checkout", "a", "b"), group("billing", "c"))));
    }

    private static TracesData.ResourceSpans group(String service, String... spanNames) {
        var spans = Stream.of(spanNames).map(name -> Fixtures.span(name, Span.Kind.SERVER)).toList();
        return new TracesData.ResourceSpans(Resource.ofService(service), service + "-url",
                List.of(new TracesData.ScopeSpans(InstrumentationScope.EMPTY, "", spans)));
    }

    private static ProfilesData.ResourceProfiles profiles(String service, String profileId) {
        return new ProfilesData.ResourceProfiles(Resource.ofService(service), "",
                List.of(new ProfilesData.ScopeProfiles(
                        InstrumentationScope.EMPTY, "", List.of(Fixtures.profile(profileId)))));
    }
}
