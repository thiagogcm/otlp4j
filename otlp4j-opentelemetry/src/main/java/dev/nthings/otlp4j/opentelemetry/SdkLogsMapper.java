package dev.nthings.otlp4j.opentelemetry;

import static dev.nthings.otlp4j.opentelemetry.SdkContexts.spanId;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.traceFlags;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.traceId;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.attributesOf;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.dropped;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.nullToEmpty;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import java.util.Collection;

final class SdkLogsMapper {

    private SdkLogsMapper() {}

    static LogsData map(Collection<LogRecordData> logs) {
        return new LogsData(SdkGroups.of(
                logs, LogRecordData::getResource, LogRecordData::getInstrumentationScopeInfo, SdkLogsMapper::logRecord,
                LogsData.ScopeLogs::new, LogsData.ResourceLogs::new));
    }

    private static LogRecord logRecord(LogRecordData log) {
        var context = log.getSpanContext();
        var body = log.getBodyValue();
        return new LogRecord(
                log.getTimestampEpochNanos(),
                log.getObservedTimestampEpochNanos(),
                LogRecord.Severity.fromNumber(log.getSeverity().getSeverityNumber()),
                nullToEmpty(log.getSeverityText()),
                body == null ? AttributeValue.empty() : SdkValues.valueOf(body),
                attributesOf(log.getAttributes()),
                dropped(log.getTotalAttributeCount(), log.getAttributes().size()),
                traceFlags(context),
                traceId(context),
                spanId(context),
                nullToEmpty(log.getEventName()));
    }
}
