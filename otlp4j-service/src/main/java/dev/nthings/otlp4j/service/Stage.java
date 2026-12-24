package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ProcessorFactory;

/// One step between the ends of a pipeline.
record Stage(ComponentId id, ProcessorFactory<?> factory) {

    ComponentKey key() {
        return new ComponentKey(ComponentKind.PROCESSOR, id);
    }
}
