package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// Implemented by a receiver, processor or exporter factory that does not support all signals, so that a
/// gateway that needs another does not build. A connector factory declares its signals in
/// [ConnectorFactory#supportedPairs()].
public interface SignalSupport {

    boolean supportsSignal(SignalDescriptor<?> signal);
}
