package dev.nthings.otlp4j.opentelemetry;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static io.opentelemetry.api.common.AttributeKey.longKey;
import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static io.opentelemetry.sdk.testing.assertj.OpenTelemetryAssertions.assertThat;
import static io.opentelemetry.sdk.testing.assertj.OpenTelemetryAssertions.equalTo;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.Resource;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class OpenTelemetryGatewayTracingTest {

    private static final ComponentId IN = ComponentId.parse("otlp/in");
    private static final ComponentId OUT = ComponentId.parse("otlp/out");

    private final InMemorySpanExporter spans = InMemorySpanExporter.create();
    private final SdkTracerProvider tracerProvider =
            SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(spans)).build();
    private final OpenTelemetryGatewayTracing tracing = OpenTelemetryGatewayTracing.create(tracerProvider);

    @AfterEach
    void close() {
        tracerProvider.close();
    }

    @Test
    void aRejectedExportIsAnErrorThatSaysWhyAndWhetherSendingAgainCanHelp() {
        var failure = new IllegalStateException("connection refused");
        var span = tracing.export(OUT, LOGS, List.of());
        span.carries(oneLogRecord(), 120);
        span.end(new DeliveryResult.Rejected(Disposition.RETRYABLE, DeliveryReason.DOWNSTREAM, "UNAVAILABLE", failure,
                null, new Provenance(OUT, ComponentKind.EXPORTER, LOGS)));

        assertThat(spans.getFinishedSpanItems()).singleElement().satisfies(exported -> assertThat(exported)
                .hasName("export logs")
                .hasNoParent()
                .hasStatus(io.opentelemetry.sdk.trace.data.StatusData.create(StatusCode.ERROR, "UNAVAILABLE"))
                .hasException(failure)
                .hasAttributesSatisfyingExactly(
                        equalTo(stringKey("otlp4j.component"), "otlp/out"),
                        equalTo(stringKey("otlp4j.signal"), "logs"),
                        equalTo(longKey("otlp4j.items"), 1),
                        equalTo(longKey("otlp4j.bytes"), 120),
                        equalTo(stringKey("otlp4j.outcome"), "retryable"),
                        equalTo(stringKey("otlp4j.reason"), "downstream")));
    }

    @Test
    void theDestinationIsToldThatTheSenderDidNotSampleItsTrace() {
        var trace = "0af7651916cd43dd8448eb211c80319c";
        var received = tracing.receive(IN, LOGS, Map.of("traceparent", List.of("00-" + trace + "-b7ad6b7169203331-00")));
        var exported = tracing.export(OUT, LOGS, received.context().stream().toList());

        assertThat(exported.context().orElseThrow().headers().get("traceparent"))
                .startsWith("00-" + trace + "-").endsWith("-00");
        exported.fail("cancelled");
        received.fail("cancelled");
        assertThat(spans.getFinishedSpanItems()).isEmpty();
    }

    private static Payload<LogsData> oneLogRecord() {
        return Payload.of(LOGS, LogsData.of(
                Resource.EMPTY, InstrumentationScope.of("lib"), List.of(LogRecord.builder().body("hello").build())));
    }
}
