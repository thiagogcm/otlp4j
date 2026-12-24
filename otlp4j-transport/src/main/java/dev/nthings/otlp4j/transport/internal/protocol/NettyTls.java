package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.transport.ClientAuth;
import dev.nthings.otlp4j.transport.Tls;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import java.io.ByteArrayInputStream;
import java.util.function.UnaryOperator;
import javax.net.ssl.SSLException;
import org.jspecify.annotations.Nullable;

/// Turns [Tls] settings into a Netty [SslContext]. Each protocol passes what it adds, which for gRPC is the
/// negotiation of HTTP/2.
public final class NettyTls {

    private NettyTls() {}

    /// The server credentials of `tls`, or null to serve plaintext.
    ///
    /// @throws IllegalArgumentException when the material is missing or invalid
    public static @Nullable SslContext server(
            Tls tls, ClientAuth clientAuth, UnaryOperator<SslContextBuilder> protocol) {
        return switch (tls) {
            case Tls.Disabled _ -> null;
            case Tls.SystemTrust _ -> throw withoutCertificate();
            case Tls.Files(var cert, var key, var trust) -> {
                requireCertificate(cert);
                var builder = SslContextBuilder.forServer(cert.toFile(), key.toFile()).clientAuth(mode(clientAuth));
                if (clientAuth != ClientAuth.NONE) {
                    requireTrust(trust);
                    builder.trustManager(trust.toFile());
                }
                yield build(protocol.apply(builder));
            }
            case Tls.Inline(var cert, var key, var trust) -> {
                requireCertificate(cert);
                var builder = SslContextBuilder
                        .forServer(new ByteArrayInputStream(cert), new ByteArrayInputStream(key))
                        .clientAuth(mode(clientAuth));
                if (clientAuth != ClientAuth.NONE) {
                    requireTrust(trust);
                    builder.trustManager(new ByteArrayInputStream(trust));
                }
                yield build(protocol.apply(builder));
            }
        };
    }

    /// The client credentials and trust of `tls`, or null for plaintext.
    ///
    /// @throws IllegalArgumentException when the material is incomplete or invalid
    public static @Nullable SslContext client(Tls tls, UnaryOperator<SslContextBuilder> protocol) {
        return switch (tls) {
            case Tls.Disabled _ -> null;
            case Tls.SystemTrust _ -> build(protocol.apply(SslContextBuilder.forClient()));
            case Tls.Files(var cert, var key, var trust) -> {
                var builder = SslContextBuilder.forClient();
                if (cert != null) {
                    builder.keyManager(cert.toFile(), key.toFile());
                }
                if (trust != null) {
                    builder.trustManager(trust.toFile());
                }
                yield build(protocol.apply(builder));
            }
            case Tls.Inline(var cert, var key, var trust) -> {
                var builder = SslContextBuilder.forClient();
                if (cert != null) {
                    builder.keyManager(new ByteArrayInputStream(cert), new ByteArrayInputStream(key));
                }
                if (trust != null) {
                    builder.trustManager(new ByteArrayInputStream(trust));
                }
                yield build(protocol.apply(builder));
            }
        };
    }

    private static SslContext build(SslContextBuilder builder) {
        try {
            return builder.build();
        } catch (SSLException e) {
            throw new IllegalArgumentException("invalid TLS material: " + e.getMessage(), e);
        }
    }

    private static void requireCertificate(@Nullable Object cert) {
        if (cert == null) {
            throw withoutCertificate();
        }
    }

    private static IllegalArgumentException withoutCertificate() {
        return new IllegalArgumentException("a server needs a certificate and its key: see Tls.certificate");
    }

    private static void requireTrust(@Nullable Object trust) {
        if (trust == null) {
            throw new IllegalArgumentException("client authentication requires a CA trust anchor");
        }
    }

    private static io.netty.handler.ssl.ClientAuth mode(ClientAuth clientAuth) {
        return switch (clientAuth) {
            case NONE -> io.netty.handler.ssl.ClientAuth.NONE;
            case OPTIONAL -> io.netty.handler.ssl.ClientAuth.OPTIONAL;
            case REQUIRE -> io.netty.handler.ssl.ClientAuth.REQUIRE;
        };
    }
}
