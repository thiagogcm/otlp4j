package dev.nthings.otlp4j.transport;

/// An OTLP transport, as `OTEL_EXPORTER_OTLP_PROTOCOL` names it: what an exporter speaks or a receiver
/// serves.
public enum OtlpProtocol {

    /// OTLP/gRPC, by default on port 4317 (`grpc`).
    GRPC(4317),

    /// OTLP/HTTP, by default on port 4318 (`http/protobuf`). An exporter sends binary protobuf. A receiver
    /// also accepts OTLP/JSON, on the same port.
    HTTP_PROTOBUF(4318);

    private final int defaultPort;

    OtlpProtocol(int defaultPort) {
        this.defaultPort = defaultPort;
    }

    /// The port an endpoint uses when the configuration names none.
    ///
    /// @return the default port
    public int defaultPort() {
        return defaultPort;
    }
}
