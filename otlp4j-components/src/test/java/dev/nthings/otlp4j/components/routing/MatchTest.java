package dev.nthings.otlp4j.components.routing;

import static dev.nthings.otlp4j.components.support.TestPayloads.traces;
import static dev.nthings.otlp4j.components.support.TestPayloads.withHeader;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.components.support.MaterialisationTrackingPayload;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.model.Attributes;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class MatchTest {

    private static final ConsumeContext NO_HEADERS = ConsumeContext.defaults();
    private static final Attributes CHECKOUT = Attributes.of("service.name", "checkout");
    private static final Attributes BILLING = Attributes.of("service.name", "billing");
    private static final Match BROKEN = Match.batch(_ -> {
        throw new AssertionError("the batch must not be read");
    });

    @Test
    void aResourceConditionComparesAStringAttribute() {
        var match = Match.resourceAttribute("service.name", "checkout");

        assertThat(holds(match, CHECKOUT)).isTrue();
        assertThat(holds(match, BILLING)).isFalse();
        assertThat(holds(match, Attributes.empty())).isFalse();
        assertThat(holds(Match.resourceAttribute("shard", "7"), Attributes.builder().put("shard", 7L).build()))
                .isFalse();
    }

    @Test
    void aRegularExpressionMatchesTheWholeValue() {
        assertThat(holds(Match.resourceAttributeRegex("service.name", "check.*"), CHECKOUT)).isTrue();
        assertThat(holds(Match.resourceAttributeRegex("service.name", "check"), CHECKOUT)).isFalse();
        assertThat(holds(Match.headerRegex("x-tenant", "acme-.*"), CHECKOUT, withHeader("x-tenant", "acme-prod")))
                .isTrue();
        assertThat(holds(Match.headerRegex("x-tenant", "acme"), CHECKOUT, withHeader("x-tenant", "acme-prod")))
                .isFalse();
    }

    @Test
    void aMalformedRegularExpressionIsRefused() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> Match.resourceAttributeRegex("service.name", "(unclosed"));
        assertThatIllegalArgumentException().isThrownBy(() -> Match.headerRegex("x-tenant", "(unclosed"));
    }

    @Test
    void aHeaderConditionIgnoresTheCaseOfTheNameAndLooksAtEveryValue() {
        var match = Match.header("X-Tenant", "acme");

        assertThat(holds(match, CHECKOUT, withHeader("x-tenant", "other", "acme"))).isTrue();
        assertThat(holds(match, CHECKOUT, withHeader("x-tenant", "other"))).isFalse();
        assertThat(holds(match, CHECKOUT)).isFalse();
    }

    @Test
    void conditionsCombine() {
        var checkout = Match.resourceAttribute("service.name", "checkout");
        var acme = Match.header("x-tenant", "acme");
        var context = withHeader("x-tenant", "acme");

        assertThat(holds(checkout.and(acme), CHECKOUT, context)).isTrue();
        assertThat(holds(checkout.and(acme), CHECKOUT)).isFalse();
        assertThat(holds(checkout.or(acme), BILLING, context)).isTrue();
        assertThat(holds(checkout.or(acme), BILLING)).isFalse();
        assertThat(holds(checkout.negate(), BILLING)).isTrue();
        assertThat(holds(checkout.negate(), CHECKOUT)).isFalse();
    }

    @Test
    void theBatchIsReadOnlyWhenTheConditionsBeforeItLeaveTheMatterOpen() {
        var payload = new MaterialisationTrackingPayload<>(traces(1));
        var checkout = Match.resourceAttribute("service.name", "checkout");

        assertThat(checkout.and(BROKEN).on(NO_HEADERS, payload).test(BILLING)).isFalse();
        assertThat(checkout.or(BROKEN).on(NO_HEADERS, payload).test(CHECKOUT)).isTrue();
        assertThat(Match.header("x-tenant", "acme").and(BROKEN).on(NO_HEADERS, payload).test(CHECKOUT)).isFalse();
        assertThat(payload.domainRequested()).isFalse();
    }

    @Test
    void aBatchConditionIsTestedOnceForAllResourceGroups() {
        var calls = new AtomicInteger();
        var test = Match.batch(batch -> {
            calls.incrementAndGet();
            return batch.itemCount() == 2;
        }).on(NO_HEADERS, traces(2));

        assertThat(test.test(CHECKOUT)).isTrue();
        assertThat(test.test(BILLING)).isTrue();
        assertThat(calls).hasValue(1);
    }

    private static boolean holds(Match match, Attributes resource) {
        return holds(match, resource, NO_HEADERS);
    }

    private static boolean holds(Match match, Attributes resource, ConsumeContext context) {
        return match.on(context, traces(1)).test(resource);
    }
}
