/// The receiving side: [ExportServer] owns the lifecycle, an [ExportEndpoint] per signal admits, decodes and
/// dispatches requests, and a [WireServer] carries them over OTLP/gRPC or OTLP/HTTP.
@NullMarked
package dev.nthings.otlp4j.transport.internal.server;

import org.jspecify.annotations.NullMarked;
