package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;

/// A component registered with a [GatewayBuilder]. Pipelines are wired from handles, so they can only name components
/// that exist, suit their place and carry their signal. Only the builder that returned a handle accepts it.
public abstract sealed class ComponentHandle permits ReceiverHandle, InputHandle, ExporterHandle, ConnectorHandle {

    private final ComponentKey key;
    private final GatewayBuilder owner;

    ComponentHandle(ComponentKey key, GatewayBuilder owner) {
        this.key = key;
        this.owner = owner;
    }

    /// The id the component is registered under.
    public final ComponentId id() {
        return key.id();
    }

    final ComponentKey key() {
        return key;
    }

    final GatewayBuilder owner() {
        return owner;
    }

    @Override
    public final String toString() {
        return id().toString();
    }
}
