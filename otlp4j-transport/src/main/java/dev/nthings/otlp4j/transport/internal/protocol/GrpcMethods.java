package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import io.grpc.MethodDescriptor;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import io.opentelemetry.proto.collector.profiles.v1development.ProfilesServiceGrpc;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import java.util.Map;

/// The OTLP/gRPC export method of each signal. The generated methods carry protobuf messages; these
/// carry whatever the caller marshals, so that the transport can send and receive encoded bytes.
public final class GrpcMethods {

    private static final Map<SignalDescriptor<?>, String> SERVICES = Map.of(
            SignalDescriptor.TRACES, TraceServiceGrpc.SERVICE_NAME,
            SignalDescriptor.METRICS, MetricsServiceGrpc.SERVICE_NAME,
            SignalDescriptor.LOGS, LogsServiceGrpc.SERVICE_NAME,
            SignalDescriptor.PROFILES, ProfilesServiceGrpc.SERVICE_NAME);

    private GrpcMethods() {}

    public static <REQ, RESP> MethodDescriptor<REQ, RESP> export(SignalDescriptor<?> signal,
            MethodDescriptor.Marshaller<REQ> request, MethodDescriptor.Marshaller<RESP> response) {
        return MethodDescriptor.newBuilder(request, response)
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICES.get(signal), "Export"))
                .build();
    }
}
