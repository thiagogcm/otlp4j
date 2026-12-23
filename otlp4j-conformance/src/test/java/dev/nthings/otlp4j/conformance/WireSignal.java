package dev.nthings.otlp4j.conformance;

import com.google.protobuf.MessageLite;
import io.grpc.MethodDescriptor;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.profiles.v1development.ProfilesServiceGrpc;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import io.opentelemetry.proto.logs.v1.ResourceLogs;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.profiles.v1development.Profile;
import io.opentelemetry.proto.profiles.v1development.ResourceProfiles;
import io.opentelemetry.proto.profiles.v1development.Sample;
import io.opentelemetry.proto.profiles.v1development.ScopeProfiles;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import java.io.ByteArrayInputStream;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/// The four signals as another OTLP implementation sees them: by path, method, and generated messages.
enum WireSignal {

    TRACES("/v1/traces", "rejectedSpans", TraceServiceGrpc.getExportMethod(),
            schemaUrl -> ExportTraceServiceRequest.newBuilder()
                    .addResourceSpans(ResourceSpans.newBuilder().setSchemaUrl(schemaUrl)).build(),
            response -> response.hasPartialSuccess(),
            response -> response.getPartialSuccess().getRejectedSpans()),

    METRICS("/v1/metrics", "rejectedDataPoints", MetricsServiceGrpc.getExportMethod(),
            schemaUrl -> ExportMetricsServiceRequest.newBuilder()
                    .addResourceMetrics(ResourceMetrics.newBuilder().setSchemaUrl(schemaUrl)).build(),
            response -> response.hasPartialSuccess(),
            response -> response.getPartialSuccess().getRejectedDataPoints()),

    LOGS("/v1/logs", "rejectedLogRecords", LogsServiceGrpc.getExportMethod(),
            schemaUrl -> ExportLogsServiceRequest.newBuilder()
                    .addResourceLogs(ResourceLogs.newBuilder().setSchemaUrl(schemaUrl)).build(),
            response -> response.hasPartialSuccess(),
            response -> response.getPartialSuccess().getRejectedLogRecords()),

    PROFILES("/v1development/profiles", "rejectedProfiles", ProfilesServiceGrpc.getExportMethod(),
            schemaUrl -> ExportProfilesServiceRequest.newBuilder()
                    .addResourceProfiles(ResourceProfiles.newBuilder().setSchemaUrl(schemaUrl)).build(),
            response -> response.hasPartialSuccess(),
            response -> response.getPartialSuccess().getRejectedProfiles());

    /// The header or metadata key in which a sender names its version of the profiles protocol.
    static final String PROFILES_VERSION = "otlp-profiles-development-version";

    private final String httpPath;
    private final String rejectedField;
    private final MethodDescriptor<?, ?> grpcMethod;
    private final Function<String, MessageLite> request;
    private final Function<byte[], OptionalLong> rejectedItems;

    <Q extends MessageLite, R extends MessageLite> WireSignal(
            String httpPath, String rejectedField, MethodDescriptor<Q, R> grpcMethod,
            Function<String, MessageLite> request, Predicate<R> partial, ToLongFunction<R> rejected) {
        this.httpPath = httpPath;
        this.rejectedField = rejectedField;
        this.grpcMethod = grpcMethod;
        this.request = request;
        this.rejectedItems = body -> {
            var response = grpcMethod.parseResponse(new ByteArrayInputStream(body));
            return partial.test(response) ? OptionalLong.of(rejected.applyAsLong(response)) : OptionalLong.empty();
        };
    }

    String httpPath() {
        return httpPath;
    }

    MethodDescriptor<?, ?> grpcMethod() {
        return grpcMethod;
    }

    /// The JSON name of the field that counts the items a partial success rejected.
    String rejectedField() {
        return rejectedField;
    }

    /// A valid export request.
    byte[] request() {
        return request(0);
    }

    /// A valid export request with `padding` bytes added.
    byte[] request(int padding) {
        return request.apply("x".repeat(padding)).toByteArray();
    }

    /// A profile whose sample names a stack that is not in the request.
    static byte[] profileWithUnknownStack() {
        return ExportProfilesServiceRequest.newBuilder()
                .addResourceProfiles(ResourceProfiles.newBuilder().addScopeProfiles(ScopeProfiles.newBuilder()
                        .addProfiles(Profile.newBuilder()
                                .addSamples(Sample.newBuilder().setStackIndex(9).addValues(1L)))))
                .build()
                .toByteArray();
    }

    /// The number of items that a response in protobuf rejects, or empty when it reports a full success.
    OptionalLong rejectedItems(byte[] response) {
        return rejectedItems.apply(response);
    }
}
