package dev.nthings.otlp4j.samples;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.transport.OtlpExporter;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// An application that submits its own telemetry to a pipeline, which masks user ids and exports over OTLP/gRPC.
///
/// The standard `OTEL_EXPORTER_OTLP_*` variables select the destination, `http://localhost:4317` by default.
public final class EmbeddedPipelineDemo {

    private static final Logger log = LoggerFactory.getLogger(EmbeddedPipelineDemo.class);
    private static final String ENDUSER_ID = "enduser.id";

    private EmbeddedPipelineDemo() {
    }

    public static void main(String[] args) throws InterruptedException {
        var exporter = OtlpExporter.fromEnvironment();
        try (var traces = Pipeline.traces()
                .filter(batch -> !batch.isEmpty())
                .map(EmbeddedPipelineDemo::redactEnduserId)
                .to(exporter)
                .start()) {
            var batch = sampleTraces();
            var result = traces.submit(batch);
            log.info("submitted {} spans to {}: {}", batch.spanCount(), exporter.endpoint(), result);
        }
    }

    private static TracesData redactEnduserId(TracesData traces) {
        return traces.mapSpans(span -> span.mapAttributes(
                attributes -> attributes.replace(ENDUSER_ID, "***")));
    }

    private static TracesData sampleTraces() {
        var scope = InstrumentationScope.of("otlp4j-demo", "1.0.0");
        var end = Instant.now();
        var span = Span.builder()
                .traceId("0102030405060708090a0b0c0d0e0f10")
                .spanId("0102030405060708")
                .name("GET /checkout")
                .kind(Span.Kind.SERVER)
                .startTime(end.minusMillis(20))
                .endTime(end)
                .attributes(Attributes.builder()
                        .put("http.request.method", "GET")
                        .put(ENDUSER_ID, "alice@example.com")
                        .build())
                .build();
        return TracesData.of(Resource.ofService("otlp4j-demo"), scope, span);
    }
}
