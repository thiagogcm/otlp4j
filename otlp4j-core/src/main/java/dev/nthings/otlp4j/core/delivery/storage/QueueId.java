package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.Signal;

/// The exporter a queue stands in front of and the signal it holds, which name it in the log and on disk.
public record QueueId(ComponentId exporter, Signal<?> signal) {}
