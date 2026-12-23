/// Connects otlp4j to OpenTelemetry Java in both directions.
@SuppressWarnings("requires-transitive-automatic") // the OpenTelemetry SDK publishes no module descriptors
module dev.nthings.otlp4j.opentelemetry {
    requires transitive dev.nthings.otlp4j.core;
    requires transitive io.opentelemetry.api;
    requires transitive io.opentelemetry.sdk.common;
    requires transitive io.opentelemetry.sdk.trace;
    requires transitive io.opentelemetry.sdk.metrics;
    requires transitive io.opentelemetry.sdk.logs;
    requires io.opentelemetry.context;
    requires static sdk.profiles;

    exports dev.nthings.otlp4j.opentelemetry;
}
