package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.model.TracesData;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.util.Collection;
import java.util.List;

final class SdkSpanExporter extends InputExporter<TracesData> implements SpanExporter {

    SdkSpanExporter(TelemetryInput<TracesData> input) {
        super(input);
    }

    @Override
    public CompletableResultCode export(Collection<SpanData> spans) {
        return submit(() -> SdkDataMapper.traces(List.copyOf(spans)));
    }
}
