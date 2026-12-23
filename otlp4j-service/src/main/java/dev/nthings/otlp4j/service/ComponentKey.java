package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;

/// What identifies a component in a gateway. The id alone does not: a receiver and an exporter may share it.
record ComponentKey(ComponentKind kind, ComponentId id) {}
