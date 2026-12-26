package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.MessageType.Kind.BOOL;
import static dev.nthings.otlp4j.codec.MessageType.Kind.BYTES;
import static dev.nthings.otlp4j.codec.MessageType.Kind.DOUBLE;
import static dev.nthings.otlp4j.codec.MessageType.Kind.ENUM;
import static dev.nthings.otlp4j.codec.MessageType.Kind.FIXED32;
import static dev.nthings.otlp4j.codec.MessageType.Kind.FIXED64;
import static dev.nthings.otlp4j.codec.MessageType.Kind.ID;
import static dev.nthings.otlp4j.codec.MessageType.Kind.INT32;
import static dev.nthings.otlp4j.codec.MessageType.Kind.INT64;
import static dev.nthings.otlp4j.codec.MessageType.Kind.SFIXED64;
import static dev.nthings.otlp4j.codec.MessageType.Kind.SINT32;
import static dev.nthings.otlp4j.codec.MessageType.Kind.STRING;
import static dev.nthings.otlp4j.codec.MessageType.Kind.UINT32;
import static dev.nthings.otlp4j.codec.MessageType.Kind.UINT64;
import static dev.nthings.otlp4j.codec.MessageType.field;

/// The messages of the four OTLP export requests, as the `.proto` files of the specification define them.
///
/// A test compares them with the code that protobuf generates from those files.
final class OtlpMessages {

    static final MessageType TRACES = new MessageType();
    static final MessageType METRICS = new MessageType();
    static final MessageType LOGS = new MessageType();
    static final MessageType PROFILES = new MessageType();

    static {
        // common/v1 and resource/v1
        var anyValue = new MessageType();
        var arrayValue = new MessageType();
        var keyValueList = new MessageType();
        var keyValue = new MessageType();
        anyValue.define(
                field(1, "stringValue", STRING),
                field(2, "boolValue", BOOL),
                field(3, "intValue", INT64),
                field(4, "doubleValue", DOUBLE),
                field(5, "arrayValue", arrayValue),
                field(6, "kvlistValue", keyValueList),
                field(7, "bytesValue", BYTES),
                field(8, "stringValueStrindex", INT32)).oneOf(1, 2, 3, 4, 5, 6, 7, 8);
        arrayValue.define(field(1, "values", anyValue).many());
        keyValueList.define(field(1, "values", keyValue).many());
        keyValue.define(
                field(1, "key", STRING),
                field(2, "value", anyValue),
                field(3, "keyStrindex", INT32));
        var scope = new MessageType();
        scope.define(
                field(1, "name", STRING),
                field(2, "version", STRING),
                field(3, "attributes", keyValue).many(),
                field(4, "droppedAttributesCount", UINT32));
        var entityRef = new MessageType();
        entityRef.define(
                field(1, "schemaUrl", STRING),
                field(2, "type", STRING),
                field(3, "idKeys", STRING).many(),
                field(4, "descriptionKeys", STRING).many());
        var resource = new MessageType();
        resource.define(
                field(1, "attributes", keyValue).many(),
                field(2, "droppedAttributesCount", UINT32),
                field(3, "entityRefs", entityRef).many());

        // trace/v1
        var event = new MessageType();
        event.define(
                field(1, "timeUnixNano", FIXED64),
                field(2, "name", STRING),
                field(3, "attributes", keyValue).many(),
                field(4, "droppedAttributesCount", UINT32));
        var spanLink = new MessageType();
        spanLink.define(
                field(1, "traceId", ID),
                field(2, "spanId", ID),
                field(3, "traceState", STRING),
                field(4, "attributes", keyValue).many(),
                field(5, "droppedAttributesCount", UINT32),
                field(6, "flags", FIXED32));
        var status = new MessageType();
        status.define(
                field(2, "message", STRING),
                field(3, "code", ENUM));
        var span = new MessageType();
        span.define(
                field(1, "traceId", ID),
                field(2, "spanId", ID),
                field(3, "traceState", STRING),
                field(4, "parentSpanId", ID),
                field(5, "name", STRING),
                field(6, "kind", ENUM),
                field(7, "startTimeUnixNano", FIXED64),
                field(8, "endTimeUnixNano", FIXED64),
                field(9, "attributes", keyValue).many(),
                field(10, "droppedAttributesCount", UINT32),
                field(11, "events", event).many(),
                field(12, "droppedEventsCount", UINT32),
                field(13, "links", spanLink).many(),
                field(14, "droppedLinksCount", UINT32),
                field(15, "status", status),
                field(16, "flags", FIXED32),
                field(17, "type", STRING));
        TRACES.define(field(1, "resourceSpans", group(
                "resource", resource, "scopeSpans", group("scope", scope, "spans", span))).many());

        // metrics/v1
        var exemplar = new MessageType();
        exemplar.define(
                field(2, "timeUnixNano", FIXED64),
                field(3, "asDouble", DOUBLE),
                field(4, "spanId", ID),
                field(5, "traceId", ID),
                field(6, "asInt", SFIXED64),
                field(7, "filteredAttributes", keyValue).many()).oneOf(3, 6);
        var number = new MessageType();
        number.define(
                field(2, "startTimeUnixNano", FIXED64),
                field(3, "timeUnixNano", FIXED64),
                field(4, "asDouble", DOUBLE),
                field(5, "exemplars", exemplar).many(),
                field(6, "asInt", SFIXED64),
                field(7, "attributes", keyValue).many(),
                field(8, "flags", UINT32)).oneOf(4, 6);
        var histogram = new MessageType();
        histogram.define(
                field(2, "startTimeUnixNano", FIXED64),
                field(3, "timeUnixNano", FIXED64),
                field(4, "count", FIXED64),
                field(5, "sum", DOUBLE),
                field(6, "bucketCounts", FIXED64).many(),
                field(7, "explicitBounds", DOUBLE).many(),
                field(8, "exemplars", exemplar).many(),
                field(9, "attributes", keyValue).many(),
                field(10, "flags", UINT32),
                field(11, "min", DOUBLE),
                field(12, "max", DOUBLE));
        var buckets = new MessageType();
        buckets.define(
                field(1, "offset", SINT32),
                field(2, "bucketCounts", UINT64).many());
        var exponentialHistogram = new MessageType();
        exponentialHistogram.define(
                field(1, "attributes", keyValue).many(),
                field(2, "startTimeUnixNano", FIXED64),
                field(3, "timeUnixNano", FIXED64),
                field(4, "count", FIXED64),
                field(5, "sum", DOUBLE),
                field(6, "scale", SINT32),
                field(7, "zeroCount", FIXED64),
                field(8, "positive", buckets),
                field(9, "negative", buckets),
                field(10, "flags", UINT32),
                field(11, "exemplars", exemplar).many(),
                field(12, "min", DOUBLE),
                field(13, "max", DOUBLE),
                field(14, "zeroThreshold", DOUBLE));
        var quantile = new MessageType();
        quantile.define(
                field(1, "quantile", DOUBLE),
                field(2, "value", DOUBLE));
        var summary = new MessageType();
        summary.define(
                field(2, "startTimeUnixNano", FIXED64),
                field(3, "timeUnixNano", FIXED64),
                field(4, "count", FIXED64),
                field(5, "sum", DOUBLE),
                field(6, "quantileValues", quantile).many(),
                field(7, "attributes", keyValue).many(),
                field(8, "flags", UINT32));
        var gauges = new MessageType();
        gauges.define(field(1, "dataPoints", number).many());
        var sums = new MessageType();
        sums.define(
                field(1, "dataPoints", number).many(),
                field(2, "aggregationTemporality", ENUM),
                field(3, "isMonotonic", BOOL));
        var histograms = new MessageType();
        histograms.define(
                field(1, "dataPoints", histogram).many(),
                field(2, "aggregationTemporality", ENUM));
        var exponentialHistograms = new MessageType();
        exponentialHistograms.define(
                field(1, "dataPoints", exponentialHistogram).many(),
                field(2, "aggregationTemporality", ENUM));
        var summaries = new MessageType();
        summaries.define(field(1, "dataPoints", summary).many());
        var metric = new MessageType();
        metric.define(
                field(1, "name", STRING),
                field(2, "description", STRING),
                field(3, "unit", STRING),
                field(5, "gauge", gauges),
                field(7, "sum", sums),
                field(9, "histogram", histograms),
                field(10, "exponentialHistogram", exponentialHistograms),
                field(11, "summary", summaries),
                field(12, "metadata", keyValue).many()).oneOf(5, 7, 9, 10, 11);
        METRICS.define(field(1, "resourceMetrics", group(
                "resource", resource, "scopeMetrics", group("scope", scope, "metrics", metric))).many());

        // logs/v1
        var logRecord = new MessageType();
        logRecord.define(
                field(1, "timeUnixNano", FIXED64),
                field(2, "severityNumber", ENUM),
                field(3, "severityText", STRING),
                field(5, "body", anyValue),
                field(6, "attributes", keyValue).many(),
                field(7, "droppedAttributesCount", UINT32),
                field(8, "flags", FIXED32),
                field(9, "traceId", ID),
                field(10, "spanId", ID),
                field(11, "observedTimeUnixNano", FIXED64),
                field(12, "eventName", STRING));
        LOGS.define(field(1, "resourceLogs", group(
                "resource", resource, "scopeLogs", group("scope", scope, "logRecords", logRecord))).many());

        // profiles/v1development
        var valueType = new MessageType();
        valueType.define(
                field(1, "typeStrindex", INT32),
                field(2, "unitStrindex", INT32));
        var sample = new MessageType();
        sample.define(
                field(1, "stackIndex", INT32),
                field(2, "attributeIndices", INT32).many(),
                field(3, "linkIndex", INT32),
                field(4, "values", INT64).many(),
                field(5, "timestampsUnixNano", FIXED64).many());
        var profile = new MessageType();
        profile.define(
                field(1, "sampleType", valueType),
                field(2, "samples", sample).many(),
                field(3, "timeUnixNano", FIXED64),
                field(4, "durationNano", UINT64),
                field(5, "periodType", valueType),
                field(6, "period", INT64),
                // The Collector writes it in hexadecimal like the ids that the specification names.
                field(7, "profileId", ID),
                field(8, "droppedAttributesCount", UINT32),
                field(9, "originalPayloadFormat", STRING),
                field(10, "originalPayload", BYTES),
                field(11, "attributeIndices", INT32).many());
        var mapping = new MessageType();
        mapping.define(
                field(1, "memoryStart", UINT64),
                field(2, "memoryLimit", UINT64),
                field(3, "fileOffset", UINT64),
                field(4, "filenameStrindex", INT32),
                field(5, "attributeIndices", INT32).many());
        var line = new MessageType();
        line.define(
                field(1, "functionIndex", INT32),
                field(2, "line", INT64),
                field(3, "column", INT64));
        var location = new MessageType();
        location.define(
                field(1, "mappingIndex", INT32),
                field(2, "address", UINT64),
                field(3, "lines", line).many(),
                field(4, "attributeIndices", INT32).many());
        var function = new MessageType();
        function.define(
                field(1, "nameStrindex", INT32),
                field(2, "systemNameStrindex", INT32),
                field(3, "filenameStrindex", INT32),
                field(4, "startLine", INT64));
        var link = new MessageType();
        link.define(
                field(1, "traceId", ID),
                field(2, "spanId", ID));
        var keyValueAndUnit = new MessageType();
        keyValueAndUnit.define(
                field(1, "keyStrindex", INT32),
                field(2, "value", anyValue),
                field(3, "unitStrindex", INT32));
        var stack = new MessageType();
        stack.define(field(1, "locationIndices", INT32).many());
        var dictionary = new MessageType();
        dictionary.define(
                field(1, "mappingTable", mapping).many(),
                field(2, "locationTable", location).many(),
                field(3, "functionTable", function).many(),
                field(4, "linkTable", link).many(),
                field(5, "stringTable", STRING).many(),
                field(6, "attributeTable", keyValueAndUnit).many(),
                field(7, "stackTable", stack).many());
        PROFILES.define(
                field(1, "resourceProfiles", group(
                        "resource", resource, "scopeProfiles", group("scope", scope, "profiles", profile))).many(),
                field(2, "dictionary", dictionary));
    }

    private OtlpMessages() {}

    /// The message that groups what one resource or one scope produced, which looks the same for all signals.
    private static MessageType group(String ownerName, MessageType owner, String childrenName, MessageType child) {
        var group = new MessageType();
        group.define(
                field(1, ownerName, owner),
                field(2, childrenName, child).many(),
                field(3, "schemaUrl", STRING));
        return group;
    }
}
