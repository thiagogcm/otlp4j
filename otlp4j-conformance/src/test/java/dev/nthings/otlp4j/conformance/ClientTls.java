package dev.nthings.otlp4j.conformance;

import dev.nthings.otlp4j.testing.TlsTestMaterial;
import io.grpc.ChannelCredentials;
import io.grpc.InsecureChannelCredentials;
import io.grpc.TlsChannelCredentials;
import io.grpc.util.CertificateUtils;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import org.jspecify.annotations.Nullable;

/// What a wire client trusts, and whether it has a certificate of its own to show.
enum ClientTls {

    PLAINTEXT,

    /// Trusts the CA of the server.
    TRUSTING,

    /// Trusts the CA of the server and has a certificate that the same CA signed.
    CERTIFIED,

    /// Trusts another certificate, and not the CA of the server.
    DISTRUSTING;

    /// The settings of a JDK client, or null for plaintext.
    @Nullable SSLContext sslContext() {
        if (this == PLAINTEXT) {
            return null;
        }
        try {
            var context = SSLContext.getInstance("TLS");
            context.init(keyManagers(), trustManagers(), null);
            return context;
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /// The settings of a gRPC client.
    ChannelCredentials channelCredentials() {
        if (this == PLAINTEXT) {
            return InsecureChannelCredentials.create();
        }
        try {
            var credentials = TlsChannelCredentials.newBuilder().trustManager(trustManagers());
            var keys = keyManagers();
            return (keys == null ? credentials : credentials.keyManager(keys)).build();
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private TrustManager[] trustManagers() throws GeneralSecurityException, IOException {
        var trusted = this == DISTRUSTING ? TlsTestMaterial.clientCertPem() : TlsTestMaterial.caPem();
        var store = emptyStore();
        store.setCertificateEntry("trusted", certificates(trusted)[0]);
        var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(store);
        return factory.getTrustManagers();
    }

    private KeyManager @Nullable [] keyManagers() throws GeneralSecurityException, IOException {
        if (this != CERTIFIED) {
            return null;
        }
        var key = CertificateUtils.getPrivateKey(new ByteArrayInputStream(TlsTestMaterial.clientKeyPem()));
        var store = emptyStore();
        store.setKeyEntry("client", key, new char[0], certificates(TlsTestMaterial.clientCertPem()));
        var factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(store, new char[0]);
        return factory.getKeyManagers();
    }

    private static KeyStore emptyStore() throws GeneralSecurityException, IOException {
        var store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);
        return store;
    }

    private static X509Certificate[] certificates(byte[] pem) throws GeneralSecurityException {
        return CertificateUtils.getX509Certificates(new ByteArrayInputStream(pem));
    }
}
