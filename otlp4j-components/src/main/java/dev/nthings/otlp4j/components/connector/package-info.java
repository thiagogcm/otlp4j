/// The built-in span metrics connector: a
/// [dev.nthings.otlp4j.components.connector.SpanMetricsConnectorFactory] that derives the rate, errors, and
/// duration of every operation from the spans of a traces pipeline and emits them into a metrics pipeline.
@NullMarked
package dev.nthings.otlp4j.components.connector;

import org.jspecify.annotations.NullMarked;
