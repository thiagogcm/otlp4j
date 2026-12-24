/// The built-in components of a gateway: the memory limiter, the filter, the samplers, and the span metrics
/// connector. They need no transport.
module dev.nthings.otlp4j.components {
    requires transitive dev.nthings.otlp4j.core;
    requires java.management;
    requires org.slf4j;
    requires static transitive org.jspecify;

    exports dev.nthings.otlp4j.components.connector;
    exports dev.nthings.otlp4j.components.memory;
    exports dev.nthings.otlp4j.components.routing;
    exports dev.nthings.otlp4j.components.sampling;
}
