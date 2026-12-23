package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Span;
import java.util.Set;

/// What tells one series of the span metrics from another.
///
/// The attribute names and values are those of the Collector's span metrics connector, so that dashboards
/// and queries written for it, such as Jaeger's service performance monitoring, also read these metrics.
sealed interface SeriesKey {

    String SERVICE_NAMESPACE = "service.namespace";
    String SERVICE_NAME = "service.name";
    String SPAN_NAME = "span.name";
    String SPAN_KIND = "span.kind";
    String STATUS_CODE = "status.code";

    /// Identifies the connector that wrote a point. Two connectors that see spans of one service, such as
    /// two replicas of a gateway, would otherwise write conflicting values to the same series.
    String INSTANCE_ID = "otlp4j.instance.id";

    Set<String> BUILT_IN_ATTRIBUTES = Set.of(SERVICE_NAME, SPAN_NAME, SPAN_KIND, STATUS_CODE, INSTANCE_ID);

    /// The attributes of the resource the series is reported under.
    Attributes resource();

    /// The attributes of the series' points, without the [#INSTANCE_ID].
    Attributes attributes();

    /// The spans of one service that share a name, a kind, a status, and the configured dimensions.
    ///
    /// @param resource   the service's namespace and name, as far as the spans' resource has them
    /// @param spanName   the span name
    /// @param kind       the span kind
    /// @param status     the span status code
    /// @param dimensions the configured dimensions the span or its resource has
    record Operation(
            Attributes resource, String spanName, Span.Kind kind, Span.Status.Code status, Attributes dimensions)
            implements SeriesKey {

        /// The service name is repeated on the points because Prometheus keeps resource attributes out of
        /// a metric's labels.
        @Override
        public Attributes attributes() {
            var attributes = Attributes.builder();
            var service = resource.get(SERVICE_NAME);
            if (service != null) {
                attributes.put(SERVICE_NAME, service);
            }
            return attributes
                    .put(SPAN_NAME, spanName)
                    .put(SPAN_KIND, "SPAN_KIND_" + kind)
                    .put(STATUS_CODE, "STATUS_CODE_" + status)
                    .putAll(dimensions)
                    .build();
        }
    }

    /// The spans that arrived when no further series was allowed, marked as the OpenTelemetry SDKs mark
    /// theirs.
    enum Overflow implements SeriesKey {
        INSTANCE;

        private static final Attributes ATTRIBUTES =
                Attributes.builder().put("otel.metric.overflow", true).build();

        @Override
        public Attributes resource() {
            return Attributes.empty();
        }

        @Override
        public Attributes attributes() {
            return ATTRIBUTES;
        }
    }
}
