/// The contracts between gateway components: signals and payloads, consumers, delivery results, policies, the
/// lifecycle and factories, the delivery queue, and self-observability. It names no transport or wire format.
module dev.nthings.otlp4j.core {
    requires transitive dev.nthings.otlp4j.model;
    requires transitive org.slf4j;
    requires static transitive org.jspecify;

    exports dev.nthings.otlp4j.core.component;
    exports dev.nthings.otlp4j.core.consumer;
    exports dev.nthings.otlp4j.core.delivery;
    exports dev.nthings.otlp4j.core.pipeline;
    exports dev.nthings.otlp4j.core.policy;
    exports dev.nthings.otlp4j.core.result;
    exports dev.nthings.otlp4j.core.signal;
    exports dev.nthings.otlp4j.core.telemetry;
}
