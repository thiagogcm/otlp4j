package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.LOGS;
import static dev.nthings.otlp4j.codec.WireMapper.METRICS;
import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.AttributeValue;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.logs.v1.LogRecord;
import io.opentelemetry.proto.logs.v1.ResourceLogs;
import io.opentelemetry.proto.logs.v1.ScopeLogs;
import io.opentelemetry.proto.metrics.v1.Metric;
import io.opentelemetry.proto.metrics.v1.NumberDataPoint;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import io.opentelemetry.proto.metrics.v1.Sum;
import io.opentelemetry.proto.resource.v1.Resource;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import io.opentelemetry.proto.trace.v1.ScopeSpans;
import io.opentelemetry.proto.trace.v1.Span;
import io.opentelemetry.proto.trace.v1.Status;
import java.util.List;
import org.junit.jupiter.api.Test;

class UnknownWireValuesTest {

    @Test
    void unknownSpanKindAndStatusDoNotDiscardTheSpan() {
        var request = ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(ResourceSpans.newBuilder()
                        .addScopeSpans(ScopeSpans.newBuilder()
                                .addSpans(Span.newBuilder()
                                        .setName("checkout")
                                        .setKindValue(999)
                                        .setStatus(Status.newBuilder().setCodeValue(999).setMessage("details")))))
                .build();

        assertThat(TRACES.toDomain(request).spans()).singleElement().satisfies(span -> {
            assertThat(span.name()).isEqualTo("checkout");
            assertThat(span.status().message()).isEqualTo("details");
        });
    }

    @Test
    void unknownTemporalityDoesNotDiscardMetricPoints() {
        var request = ExportMetricsServiceRequest.newBuilder()
                .addResourceMetrics(ResourceMetrics.newBuilder()
                        .addScopeMetrics(ScopeMetrics.newBuilder()
                                .addMetrics(Metric.newBuilder()
                                        .setName("requests")
                                        .setSum(Sum.newBuilder()
                                                .setAggregationTemporalityValue(999)
                                                .addDataPoints(NumberDataPoint.newBuilder().setAsInt(7))))))
                .build();

        var decoded = METRICS.toDomain(request);

        assertThat(decoded.metrics()).singleElement().satisfies(metric ->
                assertThat(metric.name()).isEqualTo("requests"));
        assertThat(decoded.dataPointCount()).isEqualTo(1);
    }

    @Test
    void aProfilesOnlyKeyReferenceDoesNotDiscardAnAttributesKey() {
        var attributes = List.of(
                KeyValue.newBuilder()
                        .setKey("service.name")
                        .setKeyStrindex(5)
                        .setValue(AnyValue.newBuilder().setStringValue("checkout"))
                        .build(),
                KeyValue.newBuilder()
                        .setKey("host.name")
                        .setKeyStrindex(6)
                        .setValue(AnyValue.newBuilder().setStringValue("h1"))
                        .build());

        var request = ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(ResourceSpans.newBuilder()
                        .setResource(Resource.newBuilder().addAllAttributes(attributes)))
                .build();
        assertThat(TRACES.toDomain(request).resourceSpans()).singleElement().satisfies(group ->
                assertThat(group.resource().attributes().keys()).containsExactly("service.name", "host.name"));
    }

    @Test
    void unknownSeverityDoesNotDiscardTheLogBody() {
        var request = ExportLogsServiceRequest.newBuilder()
                .addResourceLogs(ResourceLogs.newBuilder()
                        .addScopeLogs(ScopeLogs.newBuilder()
                                .addLogRecords(LogRecord.newBuilder()
                                        .setSeverityNumberValue(999)
                                        .setBody(AnyValue.newBuilder().setStringValue("checkout failed")))))
                .build();

        assertThat(LOGS.toDomain(request).logRecords()).singleElement().satisfies(record ->
                assertThat(record.body()).isEqualTo(AttributeValue.of("checkout failed")));
    }
}
