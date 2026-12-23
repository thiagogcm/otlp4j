package dev.nthings.otlp4j.core.component;

/// Implemented by a component that listens on a port.
public interface NetworkBound {

    /// The port, valid once the component has started. It is the real one when the operating system chose it.
    int port();
}
