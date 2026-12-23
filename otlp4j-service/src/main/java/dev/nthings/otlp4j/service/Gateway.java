package dev.nthings.otlp4j.service;

/// The entry point: [#builder()] describes a gateway.
public final class Gateway {

    private Gateway() {}

    public static GatewayBuilder builder() {
        return new GatewayBuilder();
    }
}
