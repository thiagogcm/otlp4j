/// Typed in-process pipelines and validated multi-signal gateways with explicit lifecycle ownership.
///
/// [dev.nthings.otlp4j.service.Gateway#builder] returns a [dev.nthings.otlp4j.service.GatewayBuilder]
/// that registers components, returns a typed handle for each, and wires pipelines from those
/// handles. Building validates the pipelines, orders them by their connector dependencies, and
/// creates every component after everything downstream of it, yielding a
/// [dev.nthings.otlp4j.service.GatewayRuntime]. The runtime starts components in that creation order,
/// rolls back on a start failure, and flushes and shuts down in the reverse order. Every component
/// invocation passes through a guard that normalizes it into a delivery result. The gateway moves
/// typed [dev.nthings.otlp4j.core.signal.Payload] instances without depending on a wire format.
/// [dev.nthings.otlp4j.service.Pipeline] provides the compact embedded API on the same builder and
/// runtime.
@NullMarked
package dev.nthings.otlp4j.service;

import org.jspecify.annotations.NullMarked;
