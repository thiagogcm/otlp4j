/// OTLP receivers and exporters, over gRPC and HTTP.
///
/// An [OtlpReceiver] and an [OtlpExporter] are immutable settings. A gateway creates its components from them. An
/// application without one opens them itself, as an [OtlpServer] or an [OtlpClient].
@NullMarked
package dev.nthings.otlp4j.transport;

import org.jspecify.annotations.NullMarked;
