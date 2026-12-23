package dev.nthings.otlp4j.core.component;

/// Creates the components of one type. [ReceiverFactory], [ProcessorFactory], [ExporterFactory] and
/// [ConnectorFactory] each add the `create` method of their kind.
///
/// A factory that fails to create a component must release what it had acquired: nobody else can.
///
/// @param <C> the configuration type
public interface ComponentFactory<C extends ComponentConfig> {

    /// The configuration of a component registered without one.
    C defaultConfig();

    /// The component type, the first half of a [ComponentId].
    String type();
}
