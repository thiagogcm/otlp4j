package dev.nthings.otlp4j.core.component;

/// Describes a component: its type, its settings, and how to create it. [ReceiverFactory], [ProcessorFactory],
/// [ExporterFactory] and [ConnectorFactory] each add the `create` method of their kind.
///
/// A factory is an immutable value, best a record with one field for each setting. A gateway can be built from it
/// several times, and creates components of its own each time.
///
/// A factory that fails to create a component must release what it had acquired: nobody else can.
public interface ComponentFactory {

    /// The component type, the first half of a [ComponentId].
    String type();
}
