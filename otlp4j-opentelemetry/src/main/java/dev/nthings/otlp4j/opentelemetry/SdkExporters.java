package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.TracesData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.trace.export.SpanExporter;

/// OpenTelemetry SDK exporters that submit to an in-process otlp4j input, such as a pipeline.
///
/// An exporter borrows its input. When the SDK shuts it down, it waits up to ten seconds for the input to deliver
/// what it was given, and leaves the input running.
public final class SdkExporters {

    private SdkExporters() {}

    public static SpanExporter spans(TelemetryInput<TracesData> input) {
        return new SdkSpanExporter(input);
    }

    /// An exporter that asks every instrument for cumulative data.
    public static MetricExporter metrics(TelemetryInput<MetricsData> input) {
        return metrics(input, AggregationTemporalitySelector.alwaysCumulative());
    }

    /// An exporter that asks each kind of instrument for the temporality `selector` gives it.
    public static MetricExporter metrics(TelemetryInput<MetricsData> input, AggregationTemporalitySelector selector) {
        return new SdkMetricExporter(input, selector);
    }

    public static LogRecordExporter logs(TelemetryInput<LogsData> input) {
        return new SdkLogRecordExporter(input);
    }
}
