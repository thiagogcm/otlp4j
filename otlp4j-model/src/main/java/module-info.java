/// The telemetry of OTLP as immutable records. It depends on nothing else.
module dev.nthings.otlp4j.model {
    requires static transitive org.jspecify;

    exports dev.nthings.otlp4j.model;
}
