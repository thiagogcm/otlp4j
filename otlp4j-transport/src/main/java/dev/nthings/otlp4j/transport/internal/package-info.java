/// The implementation of the OTLP transport. It is not exported, so gRPC, Netty, and protobuf types never
/// appear on the module's public signatures.
///
/// Both protocols share everything but the wire itself:
///
/// | Side | Shared | OTLP/gRPC | OTLP/HTTP |
/// | --- | --- | --- | --- |
/// | Exporter | [OtlpClient]: request preparation, retries, time budget, shutdown | [GrpcWire] | [HttpWire] |
/// | Receiver | [OtlpServer]: lifecycle; [ExportEndpoint]: admission, decoding, dispatch | [GrpcServer] | [HttpServer] |
@NullMarked
package dev.nthings.otlp4j.transport.internal;

import org.jspecify.annotations.NullMarked;
