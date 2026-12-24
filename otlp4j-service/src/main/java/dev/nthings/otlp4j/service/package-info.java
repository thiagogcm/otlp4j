/// Gateways and in-process pipelines, from the wiring to the running components.
///
/// A [dev.nthings.otlp4j.service.GatewayBuilder] registers components and wires them into pipelines. The
/// [dev.nthings.otlp4j.service.Gateway] it builds runs them.
/// [dev.nthings.otlp4j.service.Pipeline] is the short form for one application input and one signal.
@NullMarked
package dev.nthings.otlp4j.service;

import org.jspecify.annotations.NullMarked;
