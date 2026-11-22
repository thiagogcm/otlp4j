package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.SignalSupport;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Locale;
import java.util.Objects;

/// One component registration: the id, the factory and its configuration, and the builder that owns
/// it. [GatewayBuilder] returns a handle from every registration, and a pipeline is wired from those
/// handles, so a pipeline can only reference a component that is registered and of the right kind.
///
/// A handle belongs to the builder that created it and is rejected by any other builder.
public abstract sealed class ComponentHandle
        permits ReceiverHandle, ProcessorHandle, ExporterHandle, ConnectorHandle {

    private final ComponentId id;
    private final GatewayBuilder owner;
    private final ComponentKind kind;
    private final ComponentFactory<?> factory;
    private final ComponentConfig config;

    /// Each subclass constructor takes a factory and a config of the same config type, so
    /// [#config()] always suits the factory it is passed back to.
    ComponentHandle(
            ComponentId id, GatewayBuilder owner, ComponentKind kind, ComponentFactory<?> factory,
            ComponentConfig config) {
        if (factory == null) {
            throw new IllegalArgumentException(kind.name().toLowerCase(Locale.ROOT) + " factory must be non-null");
        }
        if (config == null) {
            throw new IllegalArgumentException(kind.name().toLowerCase(Locale.ROOT) + " config must be non-null");
        }
        this.id = Objects.requireNonNull(id, "id");
        this.owner = owner;
        this.kind = kind;
        this.factory = factory;
        this.config = config;
    }

    /// The id the component is registered under.
    ///
    /// @return the component id
    public final ComponentId id() {
        return id;
    }

    final GatewayBuilder owner() {
        return owner;
    }

    final ComponentKind kind() {
        return kind;
    }

    final ComponentFactory<?> factory() {
        return factory;
    }

    final ComponentConfig config() {
        return config;
    }

    /// Whether the registered factory accepts `signal`. A factory that does not declare
    /// [SignalSupport] accepts every signal.
    final boolean supports(SignalDescriptor<?> signal) {
        return !(factory instanceof SignalSupport support) || support.supportsSignal(signal);
    }

    @Override
    public final String toString() {
        return id.toString();
    }
}
