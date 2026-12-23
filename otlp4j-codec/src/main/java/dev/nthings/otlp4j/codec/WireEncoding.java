package dev.nthings.otlp4j.codec;

/// How the messages of one OTLP exchange are encoded. A response uses the encoding of its request.
public enum WireEncoding {

    /// Binary protobuf, the only encoding of OTLP/gRPC.
    PROTOBUF,

    /// The JSON encoding that the OTLP specification derives from ProtoJSON, which only OTLP/HTTP has.
    JSON
}
