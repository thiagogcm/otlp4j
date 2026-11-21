/// Typed in-process pipelines and the validated multi-signal gateway runtime.
///
/// This module exports the gateway builder and runtime and the validation diagnostics. It reads only
/// the core contracts and adds no third-party runtime dependency.
module dev.nthings.otlp4j.service {
    requires transitive dev.nthings.otlp4j.core;
    requires static transitive org.jspecify;

    exports dev.nthings.otlp4j.service;
    exports dev.nthings.otlp4j.service.validation;
}
