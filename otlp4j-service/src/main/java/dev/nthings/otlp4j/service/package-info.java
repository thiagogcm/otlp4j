/// Gateways and in-process pipelines, from the wiring to the running components.
///
/// A [dev.nthings.otlp4j.service.GatewayBuilder] registers components, wires them into pipelines and builds
/// a [dev.nthings.otlp4j.service.GatewayRuntime], which owns their lifecycle.
/// [dev.nthings.otlp4j.service.Pipeline] is the short form for one application input and one signal.
@NullMarked
package dev.nthings.otlp4j.service;

import org.jspecify.annotations.NullMarked;
