package dev.nthings.otlp4j.codec;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;

/// Maps the export request of one signal to the batch it carries, and back.
interface RequestMapper<T extends SignalData, REQ extends MessageLite> {

    TraceMapper TRACES = new TraceMapper();
    MetricsMapper METRICS = new MetricsMapper();
    LogsMapper LOGS = new LogsMapper();
    ProfilesMapper PROFILES = new ProfilesMapper();

    @SuppressWarnings("unchecked")
    static <T extends SignalData> RequestMapper<T, ?> of(Signal<T> signal) {
        for (var mapper : List.of(TRACES, METRICS, LOGS, PROFILES)) {
            if (mapper.signal() == signal) {
                return (RequestMapper<T, ?>) mapper;
            }
        }
        throw new IllegalArgumentException("no mapper for " + signal);
    }

    Signal<T> signal();

    Parser<REQ> parser();

    Descriptor type();

    T toDomain(REQ request);

    REQ toProto(T batch);

    /// The number of items, counted without mapping them.
    long itemCount(REQ request);

    /// The attributes of the resource of each resource group, without mapping the telemetry below it.
    List<Attributes> resourceAttributes(REQ request);

    /// Whether one encoded request after another is the request with the resource groups of both. Protobuf
    /// defines that for a message made of repeated fields. The resource groups of a profiles request refer to
    /// the dictionary of their own request, so those do not concatenate.
    boolean concatenates();
}
