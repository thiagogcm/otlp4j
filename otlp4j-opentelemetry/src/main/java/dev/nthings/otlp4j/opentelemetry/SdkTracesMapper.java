package dev.nthings.otlp4j.opentelemetry;

import static dev.nthings.otlp4j.opentelemetry.SdkContexts.linkFlags;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.spanFlags;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.spanId;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.traceId;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.traceState;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.attributesOf;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.dropped;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.data.StatusData;
import java.util.Collection;

final class SdkTracesMapper {

    private SdkTracesMapper() {}

    static TracesData map(Collection<SpanData> spans) {
        return new TracesData(SdkGroups.of(
                spans, SpanData::getResource, SpanData::getInstrumentationScopeInfo, SdkTracesMapper::span,
                TracesData.ScopeSpans::new, TracesData.ResourceSpans::new));
    }

    private static Span span(SpanData span) {
        var context = span.getSpanContext();
        var parent = span.getParentSpanContext();
        return new Span(
                traceId(context),
                spanId(context),
                spanId(parent),
                traceState(context),
                spanFlags(context, parent),
                span.getName(),
                "", // the SDK has no span type
                kind(span.getKind()),
                span.getStartEpochNanos(),
                span.getEndEpochNanos(),
                attributesOf(span.getAttributes()),
                dropped(span.getTotalAttributeCount(), span.getAttributes().size()),
                span.getEvents().stream().map(SdkTracesMapper::event).toList(),
                dropped(span.getTotalRecordedEvents(), span.getEvents().size()),
                span.getLinks().stream().map(SdkTracesMapper::link).toList(),
                dropped(span.getTotalRecordedLinks(), span.getLinks().size()),
                status(span.getStatus()));
    }

    private static Span.Event event(EventData event) {
        return new Span.Event(
                event.getEpochNanos(),
                event.getName(),
                attributesOf(event.getAttributes()),
                dropped(event.getTotalAttributeCount(), event.getAttributes().size()));
    }

    private static Span.Link link(LinkData link) {
        var context = link.getSpanContext();
        return new Span.Link(
                traceId(context),
                spanId(context),
                traceState(context),
                attributesOf(link.getAttributes()),
                dropped(link.getTotalAttributeCount(), link.getAttributes().size()),
                linkFlags(context));
    }

    private static Span.Kind kind(SpanKind kind) {
        return switch (kind) {
            case INTERNAL -> Span.Kind.INTERNAL;
            case SERVER -> Span.Kind.SERVER;
            case CLIENT -> Span.Kind.CLIENT;
            case PRODUCER -> Span.Kind.PRODUCER;
            case CONSUMER -> Span.Kind.CONSUMER;
        };
    }

    private static Span.Status status(StatusData status) {
        var code = switch (status.getStatusCode()) {
            case UNSET -> Span.Status.Code.UNSET;
            case OK -> Span.Status.Code.OK;
            case ERROR -> Span.Status.Code.ERROR;
        };
        return new Span.Status(code, status.getDescription());
    }
}
