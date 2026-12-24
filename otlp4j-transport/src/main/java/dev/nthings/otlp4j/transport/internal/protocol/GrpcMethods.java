package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.core.signal.Signal;
import io.grpc.MethodDescriptor;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import io.opentelemetry.proto.collector.profiles.v1development.ProfilesServiceGrpc;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import java.util.Map;

/// The OTLP/gRPC export method of each signal. Unlike the generated methods, these carry whatever the caller
/// marshals, so that the transport can send and receive encoded bytes.
public final class GrpcMethods {

    private static final Map<Signal<?>, String> SERVICES = Map.of(
            Signal.TRACES, TraceServiceGrpc.SERVICE_NAME,
            Signal.METRICS, MetricsServiceGrpc.SERVICE_NAME,
            Signal.LOGS, LogsServiceGrpc.SERVICE_NAME,
            Signal.PROFILES, ProfilesServiceGrpc.SERVICE_NAME);

    private GrpcMethods() {}

    public static <REQ, RESP> MethodDescriptor<REQ, RESP> export(Signal<?> signal,
            MethodDescriptor.Marshaller<REQ> request, MethodDescriptor.Marshaller<RESP> response) {
        return MethodDescriptor.newBuilder(request, response)
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICES.get(signal), "Export"))
                .build();
    }
}
