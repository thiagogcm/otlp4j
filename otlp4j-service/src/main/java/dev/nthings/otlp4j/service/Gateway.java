package dev.nthings.otlp4j.service;

/// The entry point to the gateway runtime. [#builder] returns the fluent builder that registers
/// components, returns typed handles, wires pipelines from them, and builds a [GatewayRuntime].
public final class Gateway {

    private Gateway() {}

    /// A fresh fluent builder for a gateway.
    ///
    /// @return the builder
    public static GatewayBuilder builder() {
        return new GatewayBuilder();
    }
}
