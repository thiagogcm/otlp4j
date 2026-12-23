package dev.nthings.otlp4j.transport;

/// What a receiver asks of a client's TLS certificate. It is checked against the trust material of the
/// receiver's own [Tls].
public enum ClientAuth {

    /// None is asked for.
    NONE,

    /// A client may present one, which must then be valid.
    OPTIONAL,

    /// A client without a valid one is refused at the handshake.
    REQUIRE
}
