/// Gateways and in-process pipelines.
module dev.nthings.otlp4j.service {
    requires transitive dev.nthings.otlp4j.core;
    requires static transitive org.jspecify;

    exports dev.nthings.otlp4j.service;
    exports dev.nthings.otlp4j.service.validation;
}
