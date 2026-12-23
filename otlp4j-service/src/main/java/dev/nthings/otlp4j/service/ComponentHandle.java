package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.SignalSupport;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;

/// A component registered with a [GatewayBuilder]. Pipelines are wired from handles, so they can only
/// name components that exist and are of the right kind. Only the builder that returned a handle accepts it.
public abstract sealed class ComponentHandle
        permits ReceiverHandle, ProcessorHandle, ExporterHandle, ConnectorHandle {

    private final ComponentKey key;
    private final GatewayBuilder owner;
    private final ComponentFactory<?> factory;
    private final ComponentConfig config;

    /// Each subclass constructor takes a factory and a config of the same config type, so [#config()] always
    /// suits the factory it is passed back to.
    ComponentHandle(
            ComponentId id, GatewayBuilder owner, ComponentKind kind, ComponentFactory<?> factory,
            ComponentConfig config) {
        this.key = new ComponentKey(kind, Objects.requireNonNull(id, "id"));
        this.owner = owner;
        this.factory = Objects.requireNonNull(factory, "factory");
        this.config = Objects.requireNonNull(config, "config");
    }

    /// @return the id the component is registered under
    public final ComponentId id() {
        return key.id();
    }

    final ComponentKind kind() {
        return key.kind();
    }

    final ComponentKey key() {
        return key;
    }

    final GatewayBuilder owner() {
        return owner;
    }

    final ComponentFactory<?> factory() {
        return factory;
    }

    final ComponentConfig config() {
        return config;
    }

    /// Whether the factory accepts `signal`. One that does not declare [SignalSupport] accepts all.
    final boolean supports(SignalDescriptor<?> signal) {
        return !(factory instanceof SignalSupport support) || support.supportsSignal(signal);
    }

    @Override
    public final String toString() {
        return id().toString();
    }
}
