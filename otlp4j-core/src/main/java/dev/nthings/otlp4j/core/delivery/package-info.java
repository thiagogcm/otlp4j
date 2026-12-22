/// Delivery machinery for exporters that acknowledge telemetry before it is delivered: the
/// [dev.nthings.otlp4j.core.delivery.QueuedExporter] decorator puts a bounded, batching queue with
/// optional redelivery in front of any exporter. Like the rest of the contracts module it has no logging
/// or transport dependency; losses are reported to the
/// [dev.nthings.otlp4j.core.delivery.QueueObserver] the owning component supplies.
@NullMarked
package dev.nthings.otlp4j.core.delivery;

import org.jspecify.annotations.NullMarked;
