/// The messages and services of OTLP, generated from the protobuf definitions. The codec converts the messages,
/// and the transport takes the names of the services from here.
///
/// `processcontext` is not exported, because it is not part of OTLP.
module dev.nthings.otlp4j.proto {
    requires com.google.common;
    requires com.google.common.util.concurrent.internal;
    requires com.google.protobuf;
    requires io.grpc;
    requires io.grpc.protobuf;
    requires io.grpc.stub;

    exports io.opentelemetry.proto.common.v1 to dev.nthings.otlp4j.codec;
    exports io.opentelemetry.proto.logs.v1 to dev.nthings.otlp4j.codec;
    exports io.opentelemetry.proto.metrics.v1 to dev.nthings.otlp4j.codec;
    exports io.opentelemetry.proto.profiles.v1development to dev.nthings.otlp4j.codec;
    exports io.opentelemetry.proto.resource.v1 to dev.nthings.otlp4j.codec;
    exports io.opentelemetry.proto.trace.v1 to dev.nthings.otlp4j.codec;

    exports io.opentelemetry.proto.collector.logs.v1 to dev.nthings.otlp4j.codec, dev.nthings.otlp4j.transport;
    exports io.opentelemetry.proto.collector.metrics.v1 to dev.nthings.otlp4j.codec, dev.nthings.otlp4j.transport;
    exports io.opentelemetry.proto.collector.profiles.v1development
            to dev.nthings.otlp4j.codec, dev.nthings.otlp4j.transport;
    exports io.opentelemetry.proto.collector.trace.v1 to dev.nthings.otlp4j.codec, dev.nthings.otlp4j.transport;
}
