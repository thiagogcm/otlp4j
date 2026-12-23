/// OTLP receivers and exporters, over gRPC and HTTP.
///
/// In a gateway, [OtlpReceiverFactory] and [OtlpExporterFactory] create them. An application that owns a
/// single one builds an [OtlpReceiver] or an [OtlpExporter]. Either way an [OtlpReceiverConfig] or an
/// [OtlpExporterConfig] holds its settings, among them the [OtlpProtocol].
@NullMarked
package dev.nthings.otlp4j.transport;

import org.jspecify.annotations.NullMarked;
