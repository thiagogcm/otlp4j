package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.model.MetricsData;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

final class SdkMetricExporter extends InputExporter<MetricsData> implements MetricExporter {

    private final AggregationTemporalitySelector temporalitySelector;

    SdkMetricExporter(
            TelemetryInput<MetricsData> input, AggregationTemporalitySelector temporalitySelector) {
        super(input);
        this.temporalitySelector = Objects.requireNonNull(temporalitySelector, "temporalitySelector");
    }

    @Override
    public CompletableResultCode export(Collection<MetricData> metrics) {
        return submit(() -> SdkDataMapper.metrics(List.copyOf(metrics)));
    }

    @Override
    public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
        return temporalitySelector.getAggregationTemporality(
                Objects.requireNonNull(instrumentType, "instrumentType"));
    }
}
