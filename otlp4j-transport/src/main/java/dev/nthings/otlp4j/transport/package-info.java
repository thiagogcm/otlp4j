/// The OTLP transport: exporters and receivers for OTLP/gRPC and OTLP/HTTP.
///
/// [OtlpExporter] and [OtlpReceiver] are the standalone entry points; [OtlpExporterFactory] and
/// [OtlpReceiverFactory] are the graph component factories. An exporter or receiver speaks one
/// [OtlpProtocol], OTLP/gRPC or OTLP/HTTP, chosen in its [OtlpExporterConfig] or [OtlpReceiverConfig]
/// together with [Tls] and, for the exporter, [Compression]. The gRPC and Netty code behind them
/// lives in the unexported `internal` package.
@NullMarked
package dev.nthings.otlp4j.transport;

import org.jspecify.annotations.NullMarked;
