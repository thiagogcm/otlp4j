/// The OTLP transport: [dev.nthings.otlp4j.transport.OtlpExporter] and
/// [dev.nthings.otlp4j.transport.OtlpReceiver] are the standalone entry points, and
/// [dev.nthings.otlp4j.transport.OtlpExporterFactory] and
/// [dev.nthings.otlp4j.transport.OtlpReceiverFactory] the graph component factories. OTLP/gRPC runs on
/// grpc-java and OTLP/HTTP directly on Netty, the network library that grpc-java also uses. Their types
/// and the protobuf ones stay confined to the unexported `internal` package.
@SuppressWarnings("module")
module dev.nthings.otlp4j.transport {
    requires dev.nthings.otlp4j.model;
    // The codec payload bridge, signal codecs, and delivery-result status mapping.
    requires dev.nthings.otlp4j.codec;
    // The config records expose the neutral core policies, and the exporter runtime, receiver runtime,
    // and graph adapters name core component, consumer, result, and signal types directly, so read core
    // transitively.
    requires transitive dev.nthings.otlp4j.core;
    // The names of the OTLP/gRPC services.
    requires dev.nthings.otlp4j.proto;
    requires com.google.protobuf;
    requires io.grpc;
    requires io.grpc.netty;
    // com.google.rpc.Status and RetryInfo for gRPC pushback and OTLP/HTTP error bodies. This jar declares
    // no Automatic-Module-Name, so its module name is filename-derived.
    requires proto.google.common.protos;
    requires io.netty.buffer;
    requires io.netty.codec;
    requires io.netty.codec.http;
    requires io.netty.common;
    requires io.netty.handler;
    requires io.netty.transport;
    // grpc-netty needs these two but has no module descriptor to say so. Without them OTLP/gRPC does not
    // start in an application that runs on the module path.
    requires io.netty.codec.http2;
    requires io.netty.handler.proxy;
    requires org.slf4j;

    exports dev.nthings.otlp4j.transport;
}
