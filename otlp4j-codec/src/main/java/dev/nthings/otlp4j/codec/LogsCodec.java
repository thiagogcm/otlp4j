package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED32;
import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.LogsData.ResourceLogs;
import dev.nthings.otlp4j.model.LogsData.ScopeLogs;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;

final class LogsCodec implements RequestCodec<LogsData> {

    private static final Envelope<ResourceLogs, ScopeLogs, LogRecord> ENVELOPE = new Envelope<>(
            new Envelope.Group<>(
                    ResourceLogs::new, ResourceLogs::resource, ResourceLogs::schemaUrl, ResourceLogs::scopeLogs),
            new Envelope.Group<>(ScopeLogs::new, ScopeLogs::scope, ScopeLogs::schemaUrl, ScopeLogs::logRecords));

    private static final int TIME = 1 << 3 | FIXED64;
    private static final int SEVERITY_NUMBER = 2 << 3 | VARINT;
    private static final int SEVERITY_TEXT = 3 << 3 | LENGTH_DELIMITED;
    private static final int BODY = 5 << 3 | LENGTH_DELIMITED;
    private static final int ATTRIBUTES = 6 << 3 | LENGTH_DELIMITED;
    private static final int DROPPED_ATTRIBUTES_COUNT = 7 << 3 | VARINT;
    private static final int FLAGS = 8 << 3 | FIXED32;
    private static final int TRACE_ID = 9 << 3 | LENGTH_DELIMITED;
    private static final int SPAN_ID = 10 << 3 | LENGTH_DELIMITED;
    private static final int OBSERVED_TIME = 11 << 3 | FIXED64;
    private static final int EVENT_NAME = 12 << 3 | LENGTH_DELIMITED;

    private final SizeEstimate estimate = new SizeEstimate();

    @Override
    public Signal<LogsData> signal() {
        return Signal.LOGS;
    }

    @Override
    public MessageType type() {
        return OtlpMessages.LOGS;
    }

    @Override
    public LogsData decode(WireBytes request) {
        return new LogsData(ENVELOPE.read(new WireReader(request), StringTable.NONE, LogsCodec::read));
    }

    @Override
    public WireBytes encode(LogsData batch) {
        var items = batch.itemCount();
        var out = new WireWriter(estimate.of(items));
        ENVELOPE.write(out, batch.resourceLogs(), StringIndex.NONE, LogsCodec::write);
        estimate.learn(items, out.size());
        return out.toWireBytes();
    }

    private static LogRecord read(WireReader in) {
        var time = 0L;
        var observedTime = 0L;
        var severityNumber = 0;
        var severityText = "";
        var body = AttributeValue.empty();
        var attributes = Attributes.builder();
        var droppedAttributesCount = 0;
        var flags = 0;
        var traceId = TraceId.NONE;
        var spanId = SpanId.NONE;
        var eventName = "";
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case TIME -> time = in.fixed64();
                case OBSERVED_TIME -> observedTime = in.fixed64();
                case SEVERITY_NUMBER -> severityNumber = in.varint32();
                case SEVERITY_TEXT -> severityText = in.key();
                case BODY -> body = AttributeReader.value(in, StringTable.NONE);
                case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                case DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                case FLAGS -> flags = in.fixed32();
                case TRACE_ID -> traceId = in.traceId();
                case SPAN_ID -> spanId = in.spanId();
                case EVENT_NAME -> eventName = in.key();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new LogRecord(
                time,
                observedTime,
                LogRecord.Severity.fromNumber(severityNumber),
                severityText,
                body,
                attributes.build(),
                droppedAttributesCount,
                flags,
                traceId,
                spanId,
                eventName);
    }

    private static void write(WireWriter out, LogRecord record) {
        out.string(EVENT_NAME, record.eventName());
        out.fixed64(OBSERVED_TIME, record.observedEpochNanos());
        out.spanId(SPAN_ID, record.spanId());
        out.traceId(TRACE_ID, record.traceId());
        out.fixed32(FLAGS, record.flags());
        out.uint32(DROPPED_ATTRIBUTES_COUNT, record.droppedAttributesCount());
        AttributeWriter.attributes(out, ATTRIBUTES, record.attributes());
        AttributeWriter.value(out, BODY, record.body());
        out.string(SEVERITY_TEXT, record.severityText());
        out.varint(SEVERITY_NUMBER, record.severity().number());
        out.fixed64(TIME, record.epochNanos());
    }
}
