package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/// Records the work of a gateway on each request as OpenTelemetry spans, in the
/// [OpenTelemetryGatewayMetrics#SCOPE] instrumentation scope. W3C trace context connects them to the spans of
/// the sender and of the destination.
///
/// An export that carries one request is a child of its span. One that merges several starts a trace of its own,
/// with a link to each.
///
/// It borrows the tracer provider, which the application closes after the gateway.
public final class OpenTelemetryGatewayTracing implements GatewayTracing {

    private static final AttributeKey<Long> ITEMS = AttributeKey.longKey("otlp4j.items");
    private static final AttributeKey<Long> REJECTED_ITEMS = AttributeKey.longKey("otlp4j.rejected.items");
    private static final AttributeKey<Long> BYTES = AttributeKey.longKey("otlp4j.bytes");
    private static final AttributeKey<String> REASON = AttributeKey.stringKey("otlp4j.reason");
    private static final AttributeKey<String> FAILURE = AttributeKey.stringKey("otlp4j.failure");

    private static final TextMapPropagator PROPAGATOR = W3CTraceContextPropagator.getInstance();

    private final Tracer tracer;

    private OpenTelemetryGatewayTracing(Tracer tracer) {
        this.tracer = tracer;
    }

    public static OpenTelemetryGatewayTracing create(TracerProvider tracerProvider) {
        return new OpenTelemetryGatewayTracing(
                Objects.requireNonNull(tracerProvider, "tracerProvider").get(OpenTelemetryGatewayMetrics.SCOPE));
    }

    @Override
    public Span receive(ComponentId receiver, SignalDescriptor<?> signal, Map<String, List<String>> headers) {
        return start(span("receive", receiver, signal)
                .setSpanKind(SpanKind.SERVER)
                .setParent(PROPAGATOR.extract(Context.root(), headers, RequestHeaders.INSTANCE)));
    }

    @Override
    public Span export(ComponentId exporter, SignalDescriptor<?> signal, List<TraceContext> origins) {
        var span = span("export", exporter, signal).setSpanKind(SpanKind.CLIENT);
        if (origins.size() == 1) {
            span.setParent(contextOf(origins.getFirst()));
        } else if (!origins.isEmpty()) {
            span.setNoParent();
            origins.forEach(origin -> span.addLink(
                    io.opentelemetry.api.trace.Span.fromContext(contextOf(origin)).getSpanContext()));
        }
        return start(span);
    }

    private SpanBuilder span(String operation, ComponentId component, SignalDescriptor<?> signal) {
        return tracer.spanBuilder(operation + " " + signal.signalName())
                .setAttribute(GatewayMetrics.COMPONENT, component.toString())
                .setAttribute(GatewayMetrics.SIGNAL, signal.signalName());
    }

    private static Span start(SpanBuilder builder) {
        var span = builder.startSpan();
        var headers = new HashMap<String, String>();
        PROPAGATOR.inject(Context.root().with(span), headers, Map::put);
        return new Recorded(span, headers.isEmpty() ? Optional.empty() : Optional.of(new TraceContext(headers)));
    }

    private static Context contextOf(TraceContext origin) {
        return PROPAGATOR.extract(Context.root(), origin.headers(), TraceHeaders.INSTANCE);
    }

    /// @param context present also for a span that is not sampled, so that its trace stays unsampled further on
    private record Recorded(io.opentelemetry.api.trace.Span span, Optional<TraceContext> context) implements Span {

        @Override
        public void carries(Payload<?> payload, long bytes) {
            // Counting the items takes time that a span nobody records is not worth.
            if (span.isRecording()) {
                span.setAttribute(ITEMS, payload.itemCount());
                span.setAttribute(BYTES, bytes);
            }
        }

        @Override
        public void retries(String failure) {
            span.addEvent("retry", Attributes.of(FAILURE, failure));
        }

        @Override
        public void end(DeliveryResult result) {
            switch (result) {
                case DeliveryResult.Accepted _ -> span.setAttribute(GatewayMetrics.OUTCOME, "accepted");
                case DeliveryResult.Partial partial -> span.setAttribute(GatewayMetrics.OUTCOME, "accepted")
                        .setAttribute(REJECTED_ITEMS, partial.rejectedItems());
                case DeliveryResult.Rejected rejected -> {
                    span.setAttribute(GatewayMetrics.OUTCOME, lowerCase(rejected.disposition()));
                    span.setAttribute(REASON, lowerCase(rejected.reason()));
                    span.setStatus(StatusCode.ERROR, rejected.message());
                    if (rejected.cause() != null) {
                        span.recordException(rejected.cause());
                    }
                }
            }
            span.end();
        }

        @Override
        public void fail(String reason) {
            span.setStatus(StatusCode.ERROR, reason);
            span.end();
        }

        private static String lowerCase(Enum<?> value) {
            return value.name().toLowerCase(Locale.ROOT);
        }
    }

    private enum RequestHeaders implements TextMapGetter<Map<String, List<String>>> {

        INSTANCE;

        @Override
        public Iterable<String> keys(Map<String, List<String>> headers) {
            return headers.keySet();
        }

        @Override
        public @Nullable String get(@Nullable Map<String, List<String>> headers, String name) {
            var values = headers == null ? null : headers.get(name);
            return values == null || values.isEmpty() ? null : values.getFirst();
        }
    }

    private enum TraceHeaders implements TextMapGetter<Map<String, String>> {

        INSTANCE;

        @Override
        public Iterable<String> keys(Map<String, String> headers) {
            return headers.keySet();
        }

        @Override
        public @Nullable String get(@Nullable Map<String, String> headers, String name) {
            return headers == null ? null : headers.get(name);
        }
    }
}
