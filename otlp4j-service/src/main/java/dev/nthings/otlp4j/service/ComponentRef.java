package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;

/// A created component and what it was registered as.
record ComponentRef(ComponentKey key, Component component) {}
