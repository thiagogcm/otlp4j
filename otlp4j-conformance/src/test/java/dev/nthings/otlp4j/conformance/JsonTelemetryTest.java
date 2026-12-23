package dev.nthings.otlp4j.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.testing.conformance.ConformanceSignal;
import dev.nthings.otlp4j.testing.conformance.HttpWireClient;
import dev.nthings.otlp4j.testing.conformance.TlsMode;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.ArrayValue;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.common.v1.KeyValueList;
import io.opentelemetry.proto.logs.v1.LogRecord;
import io.opentelemetry.proto.logs.v1.ResourceLogs;
import io.opentelemetry.proto.logs.v1.ScopeLogs;
import io.opentelemetry.proto.metrics.v1.AggregationTemporality;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogram;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.Gauge;
import io.opentelemetry.proto.metrics.v1.Histogram;
import io.opentelemetry.proto.metrics.v1.HistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.Metric;
import io.opentelemetry.proto.metrics.v1.NumberDataPoint;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import io.opentelemetry.proto.metrics.v1.Sum;
import io.opentelemetry.proto.profiles.v1development.Function;
import io.opentelemetry.proto.profiles.v1development.Line;
import io.opentelemetry.proto.profiles.v1development.Location;
import io.opentelemetry.proto.profiles.v1development.Profile;
import io.opentelemetry.proto.profiles.v1development.ProfilesDictionary;
import io.opentelemetry.proto.profiles.v1development.ResourceProfiles;
import io.opentelemetry.proto.profiles.v1development.Sample;
import io.opentelemetry.proto.profiles.v1development.ScopeProfiles;
import io.opentelemetry.proto.profiles.v1development.Stack;
import io.opentelemetry.proto.profiles.v1development.ValueType;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import io.opentelemetry.proto.trace.v1.ScopeSpans;
import io.opentelemetry.proto.trace.v1.Span;
import io.opentelemetry.proto.trace.v1.Status;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// Telemetry written by hand as OTLP/JSON, in the ways that clients write it, reaches the application as
/// the same telemetry in binary protobuf does.
@Timeout(60)
@DisplayName("OTLP/JSON telemetry (conformance)")
class JsonTelemetryTest {

    private static final ByteString TRACE_ID = ByteString.fromHex("5b8efff798038103d269b633813fc60c");
    private static final ByteString SPAN_ID = ByteString.fromHex("eee19b7ec3c1b174");
    private static final long TIME = 1_700_000_000_000_000_001L;

    private static final List<Object> received = new CopyOnWriteArrayList<>();

    private static OtlpReceiver receiver;
    private static HttpWireClient client;

    @BeforeAll
    static void startReceiver() {
        receiver = OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).ephemeralPort().build())
                .route(SignalDescriptor.TRACES, recorder(SignalDescriptor.TRACES))
                .route(SignalDescriptor.METRICS, recorder(SignalDescriptor.METRICS))
                .route(SignalDescriptor.LOGS, recorder(SignalDescriptor.LOGS))
                .route(SignalDescriptor.PROFILES, recorder(SignalDescriptor.PROFILES))
                .build()
                .start();
        client = new HttpWireClient(URI.create("http://127.0.0.1:" + receiver.port()), TlsMode.NONE, null);
    }

    @AfterAll
    static void stopReceiver() {
        receiver.close();
    }

    private static <T> SignalConsumer<T> recorder(SignalDescriptor<T> signal) {
        var provenance = new Provenance(ComponentId.parse("recorder"), ComponentKind.EXPORTER, signal);
        return (context, payload) -> {
            received.add(payload.data());
            return DeliveryResult.acceptedStage(provenance);
        };
    }

    @DisplayName("JSON and protobuf deliver the same telemetry")
    @ParameterizedTest(name = "{0}")
    @EnumSource(ConformanceSignal.class)
    void sameTelemetry(ConformanceSignal signal) {
        received.clear();

        assertThat(client.exportJson(signal, json(signal)).httpStatus()).hasValue(200);
        assertThat(client.exportRaw(signal, protobuf(signal).toByteArray()).httpStatus()).hasValue(200);

        assertThat(received).hasSize(2);
        assertThat(received.get(0)).isEqualTo(received.get(1));
    }

    private static String json(ConformanceSignal signal) {
        return switch (signal) {
            case TRACES -> """
                    {"resourceSpans": [{
                      "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
                      "scopeSpans": [{"scope": {"name": "manual"}, "spans": [{
                        "traceId": "5B8EFFF798038103D269B633813FC60C",
                        "spanId": "eee19b7ec3c1b174",
                        "parentSpanId": "",
                        "name": "GET /caf\u00e9 \\ud83d\\ude00",
                        "kind": 2,
                        "flags": 257,
                        "startTimeUnixNano": "1700000000000000001",
                        "endTimeUnixNano": 1.7e+18,
                        "fieldFromTheFuture": {"nested": [1, null, {"deep": true}]},
                        "attributes": [
                          {"key": "bool", "value": {"boolValue": true}},
                          {"key": "int", "value": {"intValue": "-42"}},
                          {"key": "double", "value": {"doubleValue": 0.25}},
                          {"key": "bytes", "value": {"bytesValue": "+/+/+w=="}},
                          {"key": "array", "value": {"arrayValue": {"values": [{"stringValue": "a"}, {"intValue": 7}]}}},
                          {"key": "map", "value": {"kvlistValue": {"values": [{"key": "k", "value": {"stringValue": "v"}}]}}}
                        ],
                        "events": [{"timeUnixNano": "1700000000000000001", "name": "retry"}],
                        "links": [{"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "eee19b7ec3c1b174"}],
                        "status": {"code": 2, "message": "line\\nbreak"}
                      }]}]
                    }]}
                    """;
            case METRICS -> """
                    {"resourceMetrics": [{"scopeMetrics": [{"metrics": [
                      {"name": "gauge", "unit": "1", "gauge": {"dataPoints": [
                        {"timeUnixNano": "1700000000000000001", "asDouble": 1234.5678e-3},
                        {"timeUnixNano": "1700000000000000001", "asDouble": "-Infinity"},
                        {"timeUnixNano": "1700000000000000001", "asDouble": 3}]}},
                      {"name": "sum", "sum": {"aggregationTemporality": 2, "isMonotonic": true, "dataPoints": [
                        {"timeUnixNano": "1700000000000000001", "asInt": "-9223372036854775808"}]}},
                      {"name": "histogram", "histogram": {"aggregationTemporality": 1, "dataPoints": [
                        {"timeUnixNano": "1700000000000000001", "count": "3", "sum": 4.5,
                         "bucketCounts": ["1", 2], "explicitBounds": [0.5]}]}},
                      {"name": "exponential", "exponentialHistogram": {"aggregationTemporality": 1, "dataPoints": [
                        {"timeUnixNano": "1700000000000000001", "count": "3", "scale": -1, "zeroCount": "1",
                         "positive": {"offset": -2, "bucketCounts": ["2"]}}]}}
                    ]}]}]}
                    """;
            case LOGS -> """
                    {"resourceLogs": [{"scopeLogs": [{"schemaUrl": "https://example.com/schema", "logRecords": [{
                      "timeUnixNano": "1700000000000000001",
                      "severityNumber": 17,
                      "severityText": "ERROR",
                      "body": {"stringValue": "payment failed"},
                      "droppedAttributesCount": 4294967295,
                      "traceId": "5b8efff798038103d269b633813fc60c",
                      "spanId": "eee19b7ec3c1b174",
                      "eventName": "payment.failed"
                    }]}]}]}
                    """;
            case PROFILES -> """
                    {
                      "resourceProfiles": [{"scopeProfiles": [{"profiles": [{
                        "profileId": "5b8efff798038103d269b633813fc60c",
                        "timeUnixNano": "1700000000000000001",
                        "durationNano": "5000000",
                        "sampleType": {"typeStrindex": 1, "unitStrindex": 2},
                        "samples": [{"stackIndex": 1, "values": ["30", 1], "timestampsUnixNano": ["1700000000000000001", 1.7e18]}],
                        "originalPayloadFormat": "pprof",
                        "originalPayload": "AQID"
                      }]}]}],
                      "dictionary": {
                        "stringTable": ["", "cpu", "nanoseconds", "handle"],
                        "mappingTable": [{}],
                        "functionTable": [{}, {"nameStrindex": 3, "startLine": "40"}],
                        "locationTable": [{}, {"address": "4660", "lines": [{"functionIndex": 1, "line": "44"}]}],
                        "linkTable": [{}],
                        "attributeTable": [{}],
                        "stackTable": [{}, {"locationIndices": [1]}]
                      }
                    }
                    """;
        };
    }

    private static Message protobuf(ConformanceSignal signal) {
        return switch (signal) {
            case TRACES -> traces();
            case METRICS -> metrics();
            case LOGS -> logs();
            case PROFILES -> profiles();
        };
    }

    private static ExportTraceServiceRequest traces() {
        var array = ArrayValue.newBuilder().addValues(text("a")).addValues(AnyValue.newBuilder().setIntValue(7));
        var span = Span.newBuilder()
                .setTraceId(TRACE_ID)
                .setSpanId(SPAN_ID)
                .setName("GET /caf\u00e9 \ud83d\ude00")
                .setKind(Span.SpanKind.SPAN_KIND_SERVER)
                .setFlags(257)
                .setStartTimeUnixNano(TIME)
                .setEndTimeUnixNano(1_700_000_000_000_000_000L)
                .addAttributes(attribute("bool", AnyValue.newBuilder().setBoolValue(true).build()))
                .addAttributes(attribute("int", AnyValue.newBuilder().setIntValue(-42).build()))
                .addAttributes(attribute("double", AnyValue.newBuilder().setDoubleValue(0.25).build()))
                .addAttributes(attribute("bytes",
                        AnyValue.newBuilder().setBytesValue(ByteString.fromHex("fbffbffb")).build()))
                .addAttributes(attribute("array", AnyValue.newBuilder().setArrayValue(array).build()))
                .addAttributes(attribute("map", AnyValue.newBuilder()
                        .setKvlistValue(KeyValueList.newBuilder().addValues(attribute("k", text("v")))).build()))
                .addEvents(Span.Event.newBuilder().setTimeUnixNano(TIME).setName("retry"))
                .addLinks(Span.Link.newBuilder().setTraceId(TRACE_ID).setSpanId(SPAN_ID))
                .setStatus(Status.newBuilder().setCode(Status.StatusCode.STATUS_CODE_ERROR).setMessage("line\nbreak"));
        var resourceSpans = ResourceSpans.newBuilder();
        resourceSpans.getResourceBuilder().addAttributes(attribute("service.name", text("checkout")));
        var scopeSpans = ScopeSpans.newBuilder().addSpans(span);
        scopeSpans.getScopeBuilder().setName("manual");
        return ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(resourceSpans.addScopeSpans(scopeSpans))
                .build();
    }

    private static ExportMetricsServiceRequest metrics() {
        var gauge = Gauge.newBuilder()
                .addDataPoints(NumberDataPoint.newBuilder().setTimeUnixNano(TIME).setAsDouble(1.2345678))
                .addDataPoints(NumberDataPoint.newBuilder().setTimeUnixNano(TIME).setAsDouble(Double.NEGATIVE_INFINITY))
                .addDataPoints(NumberDataPoint.newBuilder().setTimeUnixNano(TIME).setAsDouble(3));
        var sum = Sum.newBuilder()
                .setAggregationTemporality(AggregationTemporality.AGGREGATION_TEMPORALITY_CUMULATIVE)
                .setIsMonotonic(true)
                .addDataPoints(NumberDataPoint.newBuilder().setTimeUnixNano(TIME).setAsInt(Long.MIN_VALUE));
        var histogram = Histogram.newBuilder()
                .setAggregationTemporality(AggregationTemporality.AGGREGATION_TEMPORALITY_DELTA)
                .addDataPoints(HistogramDataPoint.newBuilder().setTimeUnixNano(TIME).setCount(3).setSum(4.5)
                        .addBucketCounts(1).addBucketCounts(2).addExplicitBounds(0.5));
        var point = ExponentialHistogramDataPoint.newBuilder()
                .setTimeUnixNano(TIME).setCount(3).setScale(-1).setZeroCount(1);
        point.getPositiveBuilder().setOffset(-2).addBucketCounts(2);
        var exponential = ExponentialHistogram.newBuilder()
                .setAggregationTemporality(AggregationTemporality.AGGREGATION_TEMPORALITY_DELTA)
                .addDataPoints(point);
        return ExportMetricsServiceRequest.newBuilder()
                .addResourceMetrics(ResourceMetrics.newBuilder().addScopeMetrics(ScopeMetrics.newBuilder()
                        .addMetrics(Metric.newBuilder().setName("gauge").setUnit("1").setGauge(gauge))
                        .addMetrics(Metric.newBuilder().setName("sum").setSum(sum))
                        .addMetrics(Metric.newBuilder().setName("histogram").setHistogram(histogram))
                        .addMetrics(Metric.newBuilder().setName("exponential").setExponentialHistogram(exponential))))
                .build();
    }

    private static ExportLogsServiceRequest logs() {
        var record = LogRecord.newBuilder()
                .setTimeUnixNano(TIME)
                .setSeverityNumberValue(17)
                .setSeverityText("ERROR")
                .setBody(text("payment failed"))
                .setDroppedAttributesCount(-1)
                .setTraceId(TRACE_ID)
                .setSpanId(SPAN_ID)
                .setEventName("payment.failed");
        return ExportLogsServiceRequest.newBuilder()
                .addResourceLogs(ResourceLogs.newBuilder().addScopeLogs(
                        ScopeLogs.newBuilder().setSchemaUrl("https://example.com/schema").addLogRecords(record)))
                .build();
    }

    private static ExportProfilesServiceRequest profiles() {
        var profile = Profile.newBuilder()
                .setProfileId(TRACE_ID)
                .setTimeUnixNano(TIME)
                .setDurationNano(5_000_000)
                .setSampleType(ValueType.newBuilder().setTypeStrindex(1).setUnitStrindex(2))
                .addSamples(Sample.newBuilder().setStackIndex(1).addValues(30).addValues(1)
                        .addTimestampsUnixNano(TIME).addTimestampsUnixNano(1_700_000_000_000_000_000L))
                .setOriginalPayloadFormat("pprof")
                .setOriginalPayload(ByteString.fromHex("010203"));
        var dictionary = ProfilesDictionary.newBuilder()
                .addAllStringTable(List.of("", "cpu", "nanoseconds", "handle"))
                .addFunctionTable(Function.getDefaultInstance())
                .addFunctionTable(Function.newBuilder().setNameStrindex(3).setStartLine(40))
                .addLocationTable(Location.getDefaultInstance())
                .addLocationTable(Location.newBuilder().setAddress(0x1234)
                        .addLines(Line.newBuilder().setFunctionIndex(1).setLine(44)))
                .addStackTable(Stack.getDefaultInstance())
                .addStackTable(Stack.newBuilder().addLocationIndices(1));
        dictionary.addMappingTableBuilder();
        dictionary.addLinkTableBuilder();
        dictionary.addAttributeTableBuilder();
        return ExportProfilesServiceRequest.newBuilder()
                .addResourceProfiles(ResourceProfiles.newBuilder()
                        .addScopeProfiles(ScopeProfiles.newBuilder().addProfiles(profile)))
                .setDictionary(dictionary)
                .build();
    }

    private static KeyValue attribute(String key, AnyValue value) {
        return KeyValue.newBuilder().setKey(key).setValue(value).build();
    }

    private static AnyValue text(String value) {
        return AnyValue.newBuilder().setStringValue(value).build();
    }
}
