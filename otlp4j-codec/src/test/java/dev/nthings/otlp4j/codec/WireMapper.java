package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;

/// Lets a test give a [RequestCodec] generated messages, and look at what it writes as one.
record WireMapper<T extends SignalData, REQ extends MessageLite>(RequestCodec<T> codec, Parser<REQ> parser) {

    static final WireMapper<TracesData, ExportTraceServiceRequest> TRACES =
            of(ReferenceMapper.TRACES);
    static final WireMapper<MetricsData, ExportMetricsServiceRequest> METRICS =
            of(ReferenceMapper.METRICS);
    static final WireMapper<LogsData, ExportLogsServiceRequest> LOGS =
            of(ReferenceMapper.LOGS);
    static final WireMapper<ProfilesData, ExportProfilesServiceRequest> PROFILES =
            of(ReferenceMapper.PROFILES);

    private static <T extends SignalData, REQ extends MessageLite> WireMapper<T, REQ> of(
            ReferenceMapper<T, REQ> reference) {
        return new WireMapper<>(RequestCodecs.of(reference.signal()), reference.parser());
    }

    T toDomain(REQ request) {
        return codec.decode(WireValidator.check(WireBytes.of(request.toByteArray()), codec.type()));
    }

    REQ toProto(T batch) {
        var bytes = codec.encode(batch).toByteArray();
        try {
            var request = parser.parseFrom(bytes);
            assertThat(request.toByteArray()).as("what is written is what protobuf would write").isEqualTo(bytes);
            return request;
        } catch (InvalidProtocolBufferException e) {
            throw new AssertionError(e);
        }
    }
}
