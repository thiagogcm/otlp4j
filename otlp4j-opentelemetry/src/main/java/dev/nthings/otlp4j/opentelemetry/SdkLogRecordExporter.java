package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.model.LogsData;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import java.util.Collection;
import java.util.List;

final class SdkLogRecordExporter extends InputExporter<LogsData> implements LogRecordExporter {

    SdkLogRecordExporter(TelemetryInput<LogsData> input) {
        super(input);
    }

    @Override
    public CompletableResultCode export(Collection<LogRecordData> logs) {
        return submit(() -> SdkDataMapper.logs(List.copyOf(logs)));
    }
}
