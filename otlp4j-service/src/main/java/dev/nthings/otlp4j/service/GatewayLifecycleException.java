package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import org.jspecify.annotations.Nullable;

/// A gateway could not start, flush, or shut down, because a component failed or ran out of time.
public final class GatewayLifecycleException extends RuntimeException {

    private final transient @Nullable ComponentId component;

    /// @param component the component at fault, or null when it is not one component's
    /// @param message   what went wrong
    /// @param cause     the underlying failure, if any
    GatewayLifecycleException(@Nullable ComponentId component, String message, @Nullable Throwable cause) {
        super(message, cause);
        this.component = component;
    }

    /// @return the component at fault, or null when it is not one component's
    public @Nullable ComponentId component() {
        return component;
    }
}
