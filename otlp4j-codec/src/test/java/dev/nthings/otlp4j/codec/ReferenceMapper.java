package dev.nthings.otlp4j.codec;

import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// Maps the generated messages of one signal to the batch they carry, and back.
///
/// It says the same as a [RequestCodec] with the code that protobuf generates from the specification, so the tests
/// compare the two.
interface ReferenceMapper<T extends SignalData, REQ extends MessageLite> {

    TraceMapper TRACES = new TraceMapper();
    MetricsMapper METRICS = new MetricsMapper();
    LogsMapper LOGS = new LogsMapper();
    ProfilesMapper PROFILES = new ProfilesMapper();

    Signal<T> signal();

    Parser<REQ> parser();

    T toDomain(REQ request);

    REQ toProto(T batch);
}
