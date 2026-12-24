package dev.nthings.otlp4j.transport;

import java.nio.file.Path;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

/// The TLS of a transport: none, the trust of the JVM, or certificates of its own in PEM form, from files or from
/// memory. A server needs a certificate and a key. A client that has them presents them, for mutual TLS.
public sealed interface Tls
        permits Tls.Disabled, Tls.SystemTrust, Tls.Files, Tls.Inline {

    /// Plaintext.
    static Tls disabled() {
        return Disabled.INSTANCE;
    }

    /// A client that trusts what the JVM trusts.
    static Tls systemTrust() {
        return SystemTrust.INSTANCE;
    }

    /// A client that trusts the certificates in `trustFile` only.
    static Tls trust(Path trustFile) {
        return new Files(null, null, trustFile);
    }

    /// A server with a certificate, or a client that presents one and trusts what the JVM trusts.
    static Tls certificate(Path certFile, Path keyFile) {
        return certificate(certFile, keyFile, null);
    }

    /// A server or a client with a certificate and trust of its own.
    ///
    /// @param trustFile what a client trusts in place of what the JVM trusts, and what a server checks client
    ///                  certificates against, or null
    static Tls certificate(Path certFile, Path keyFile, @Nullable Path trustFile) {
        return new Files(certFile, keyFile, trustFile);
    }

    /// A client that trusts the PEM certificates in `trust` only.
    static Tls trust(byte[] trust) {
        return new Inline(null, null, trust);
    }

    /// As [#certificate(Path, Path)], with the PEM bytes.
    static Tls certificate(byte[] cert, byte[] key) {
        return certificate(cert, key, null);
    }

    /// As [#certificate(Path, Path, Path)], with the PEM bytes.
    static Tls certificate(byte[] cert, byte[] key, byte @Nullable [] trust) {
        return new Inline(cert, key, trust);
    }

    private static void requireTogether(@Nullable Object cert, @Nullable Object key) {
        if ((cert == null) != (key == null)) {
            throw new IllegalArgumentException("a certificate and its key must be given together");
        }
    }

    record Disabled() implements Tls {
        private static final Disabled INSTANCE = new Disabled();
    }

    record SystemTrust() implements Tls {
        private static final SystemTrust INSTANCE = new SystemTrust();
    }

    record Files(@Nullable Path certFile, @Nullable Path keyFile, @Nullable Path trustFile) implements Tls {
        public Files {
            requireTogether(certFile, keyFile);
        }
    }

    /// Copies the arrays on the way in and out, so it cannot be changed.
    record Inline(byte @Nullable [] cert, byte @Nullable [] key, byte @Nullable [] trust) implements Tls {
        public Inline {
            requireTogether(cert, key);
            cert = cert == null ? null : cert.clone();
            key = key == null ? null : key.clone();
            trust = trust == null ? null : trust.clone();
        }

        @Override
        public byte @Nullable [] cert() {
            return cert == null ? null : cert.clone();
        }

        @Override
        public byte @Nullable [] key() {
            return key == null ? null : key.clone();
        }

        @Override
        public byte @Nullable [] trust() {
            return trust == null ? null : trust.clone();
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Inline that
                    && Arrays.equals(cert, that.cert)
                    && Arrays.equals(key, that.key)
                    && Arrays.equals(trust, that.trust);
        }

        @Override
        public int hashCode() {
            var result = Arrays.hashCode(cert);
            result = 31 * result + Arrays.hashCode(key);
            return 31 * result + Arrays.hashCode(trust);
        }
    }
}
