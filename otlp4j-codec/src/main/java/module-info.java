/// Converts payloads and delivery results to OTLP messages and back. It is internal: applications use the
/// payloads of core.
@SuppressWarnings("module")
module dev.nthings.otlp4j.codec {
    requires transitive dev.nthings.otlp4j.model;
    requires dev.nthings.otlp4j.proto;
    requires transitive dev.nthings.otlp4j.core;
    requires com.google.protobuf;
    requires tools.jackson.core;

    exports dev.nthings.otlp4j.codec to dev.nthings.otlp4j.transport;
}
