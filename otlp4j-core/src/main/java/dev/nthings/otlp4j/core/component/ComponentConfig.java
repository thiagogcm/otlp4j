package dev.nthings.otlp4j.core.component;

/// The configuration of a component. Each factory names the type it takes, so the compiler checks the match.
public interface ComponentConfig {

    None NONE = new None();

    /// The configuration of a component that has no settings.
    record None() implements ComponentConfig {}
}
