package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.core.signal.Signal;
import io.grpc.MethodDescriptor;
import java.util.Map;

/// The OTLP/gRPC export method of each signal. They carry whatever the caller marshals, so that the transport can
/// send and receive encoded bytes.
public final class GrpcMethods {

    private static final Map<Signal<?>, String> SERVICES = Map.of(
            Signal.TRACES, "opentelemetry.proto.collector.trace.v1.TraceService",
            Signal.METRICS, "opentelemetry.proto.collector.metrics.v1.MetricsService",
            Signal.LOGS, "opentelemetry.proto.collector.logs.v1.LogsService",
            Signal.PROFILES, "opentelemetry.proto.collector.profiles.v1development.ProfilesService");

    private GrpcMethods() {}

    public static <REQ, RESP> MethodDescriptor<REQ, RESP> export(Signal<?> signal,
            MethodDescriptor.Marshaller<REQ> request, MethodDescriptor.Marshaller<RESP> response) {
        return MethodDescriptor.newBuilder(request, response)
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICES.get(signal), "Export"))
                .build();
    }
}
