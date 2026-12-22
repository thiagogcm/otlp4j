package dev.nthings.otlp4j.core.signal;

/// Weighs a payload in bytes for a component that bounds or caps work by size, such as an exporter
/// queue. A payload that holds items weighs at least one byte: a sizer that cannot weigh it throws, and
/// the component refuses the payload.
@FunctionalInterface
public interface PayloadSizer {

    /// The weight of `payload` in bytes.
    ///
    /// @param payload the payload to weigh
    /// @return the weight, zero only for a payload without content
    long sizeOf(Payload<?> payload);
}
