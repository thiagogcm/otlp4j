package dev.nthings.otlp4j.testing;

import java.io.IOException;
import java.io.UncheckedIOException;

/// Certificates and keys for TLS tests, in PEM: a CA, and a server and a client certificate that it signed. The
/// server certificate is for `localhost` and `127.0.0.1`.
public final class TlsTestMaterial {

    private TlsTestMaterial() {}

    public static byte[] caPem() {
        return resource("ca.pem");
    }

    public static byte[] serverCertPem() {
        return resource("server-cert.pem");
    }

    public static byte[] serverKeyPem() {
        return resource("server-key.pem");
    }

    public static byte[] clientCertPem() {
        return resource("client-cert.pem");
    }

    public static byte[] clientKeyPem() {
        return resource("client-key.pem");
    }

    private static byte[] resource(String name) {
        try (var pem = TlsTestMaterial.class.getResourceAsStream("tls/" + name)) {
            if (pem == null) {
                throw new IllegalStateException("no such TLS test resource: " + name);
            }
            return pem.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
