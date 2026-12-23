/// OTLP receivers and exporters, over gRPC and HTTP.
module dev.nthings.otlp4j.transport {
    requires dev.nthings.otlp4j.model;
    requires dev.nthings.otlp4j.codec;
    requires transitive dev.nthings.otlp4j.core;
    requires dev.nthings.otlp4j.proto;
    requires com.google.protobuf;
    requires io.grpc;
    requires io.grpc.netty;
    // This jar declares no Automatic-Module-Name, so its module name comes from the file name.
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
