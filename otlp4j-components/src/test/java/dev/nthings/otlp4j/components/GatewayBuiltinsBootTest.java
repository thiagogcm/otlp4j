package dev.nthings.otlp4j.components;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.components.memory.MemoryLimiterProcessorFactory;
import dev.nthings.otlp4j.components.memory.MemoryLimiterConfig;
import dev.nthings.otlp4j.components.routing.FilterConfig;
import dev.nthings.otlp4j.components.routing.FilterProcessorFactory;
import dev.nthings.otlp4j.components.routing.MatchRule;
import dev.nthings.otlp4j.components.routing.MatchSpec;
import dev.nthings.otlp4j.components.support.GraphReceiverFactory;
import dev.nthings.otlp4j.components.support.TestConsumeContext;
import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// Boots a real [dev.nthings.otlp4j.service.GatewayRuntime] wiring the built-in processors - memory
/// limiter and filter - fed by an in-process receiver and terminated by capturing exporters, and proves
/// data flows through both: the memory limiter admits under the configured threshold, and two filter
/// branches split one mixed-resource payload so each exporter receives exactly its own service.
@DisplayName("Built-in components booted in a gateway")
@Timeout(30)
class GatewayBuiltinsBootTest {

    private static final ComponentId RECV = ComponentId.parse("in");
    private static final ComponentId MEMLIMIT = ComponentId.parse("memlimit");
    private static final ComponentId KEEP_CHECKOUT = ComponentId.parse("keep-checkout");
    private static final ComponentId KEEP_BILLING = ComponentId.parse("keep-billing");
    private static final ComponentId EXP_CHECKOUT = ComponentId.parse("out-checkout");
    private static final ComponentId EXP_BILLING = ComponentId.parse("out-billing");

    @DisplayName("filter branches split a mixed-resource payload")
    @Test
    void filterBranchesSplitAMixedResourcePayload() {
        var checkoutReceived = new CopyOnWriteArrayList<Payload<?>>();
        var billingReceived = new CopyOnWriteArrayList<Payload<?>>();
        var recv = new GraphReceiverFactory();

        var gw = Gateway.builder();
        var in = gw.receiver(RECV, recv);
        var memlimit = gw.processor(MEMLIMIT, new MemoryLimiterProcessorFactory(),
                new MemoryLimiterConfig(Duration.ofSeconds(1), Long.MAX_VALUE, 0, Duration.ofSeconds(1)));
        var keepCheckout = gw.processor(KEEP_CHECKOUT, new FilterProcessorFactory(), keepService("checkout"));
        var keepBilling = gw.processor(KEEP_BILLING, new FilterProcessorFactory(), keepService("billing"));
        var checkoutOut = gw.exporter(EXP_CHECKOUT, capturingInto(checkoutReceived));
        var billingOut = gw.exporter(EXP_BILLING, capturingInto(billingReceived));

        // Two branches off the same receiver, each with its own filter. The checkout branch also runs
        // through the memory limiter.
        gw.pipeline(PipelineId.of(TRACES, "checkout"),
                p -> p.from(in).via(memlimit, keepCheckout).to(checkoutOut));
        gw.pipeline(PipelineId.of(TRACES, "billing"),
                p -> p.from(in).via(keepBilling).to(billingOut));
        var runtime = gw.build();
        runtime.start();

        // One payload mixing both services, billing first: each branch must take only its own.
        var mixed = Payload.of(TRACES, new TracesData(List.of(
                resourceSpans("billing", 2), resourceSpans("checkout", 3))));
        var result = recv.deliver(TRACES, new TestConsumeContext(), mixed);

        // Admitted: the memory limiter is under the configured threshold.
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(billingReceived).singleElement().satisfies(payload -> {
            assertThat(payload.itemCount()).isEqualTo(2L);
            assertThat(services(payload)).containsExactly("billing");
        });
        assertThat(checkoutReceived).singleElement().satisfies(payload -> {
            assertThat(payload.itemCount()).isEqualTo(3L);
            assertThat(services(payload)).containsExactly("checkout");
        });
        runtime.close();
    }

    /// A branch filter that keeps only resource groups whose `service.name` equals `service`.
    private static FilterConfig keepService(String service) {
        return FilterConfig.keep(
                MatchSpec.of(MatchRule.builder().resourceAttribute("service.name", service).build()));
    }

    private static List<String> services(Payload<?> payload) {
        return payload.routingMetadata().resources().stream()
                .map(attributes -> attributes.getString("service.name"))
                .toList();
    }

    private static ExporterFactory<ComponentConfig.None> capturingInto(List<Payload<?>> sink) {
        return ExporterFactory.of("capture", (ctx, data, provenance) -> {
            sink.add(data);
            return DeliveryResult.acceptedStage(provenance);
        });
    }

    private static TracesData.ResourceSpans resourceSpans(String serviceName, int spanCount) {
        var spans = new ArrayList<Span>();
        for (var i = 0; i < spanCount; i++) {
            spans.add(Fixtures.span("span-" + i, Span.Kind.SERVER));
        }
        var resource = Resource.of(Attributes.builder().put("service.name", serviceName).build());
        return new TracesData.ResourceSpans(
                resource, "", List.of(new TracesData.ScopeSpans(InstrumentationScope.EMPTY, "", spans)));
    }
}
