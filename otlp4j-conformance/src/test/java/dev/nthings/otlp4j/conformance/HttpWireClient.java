package dev.nthings.otlp4j.conformance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.concurrent.CompletableFuture;

/// An OTLP/HTTP sender that shares no code with otlp4j: the JDK client and the generated messages.
final class HttpWireClient implements AutoCloseable {

    static final String PROTOBUF = "application/x-protobuf";
    static final String JSON = "application/json";

    private final URI endpoint;
    private final HttpClient client;

    HttpWireClient(int port, ClientTls tls) {
        var sslContext = tls.sslContext();
        endpoint = URI.create((sslContext == null ? "http" : "https") + "://127.0.0.1:" + port);
        var builder = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1);
        client = (sslContext == null ? builder : builder.sslContext(sslContext)).build();
    }

    /// Sends a valid request.
    HttpResponse<byte[]> export(WireSignal signal) {
        return send(post(signal, PROTOBUF, signal.request()));
    }

    /// Starts a request to the path of `signal`, for a test to complete.
    HttpRequest.Builder post(WireSignal signal, String contentType, byte[] body) {
        return post(signal, body).header("Content-Type", contentType);
    }

    /// Starts a request without a content type to the path of `signal`, for a test to complete.
    HttpRequest.Builder post(WireSignal signal, byte[] body) {
        return HttpRequest.newBuilder(endpoint.resolve(signal.httpPath())).POST(BodyPublishers.ofByteArray(body));
    }

    HttpResponse<byte[]> send(HttpRequest.Builder request) {
        try {
            return client.send(request.build(), BodyHandlers.ofByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    CompletableFuture<HttpResponse<byte[]>> sendAsync(HttpRequest.Builder request) {
        return client.sendAsync(request.build(), BodyHandlers.ofByteArray());
    }

    @Override
    public void close() {
        client.close();
    }
}
