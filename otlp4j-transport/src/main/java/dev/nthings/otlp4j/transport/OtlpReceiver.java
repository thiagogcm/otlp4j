package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.transport.internal.server.ExportServer;
import dev.nthings.otlp4j.transport.internal.server.ReceiverSettings;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/// A receiver that serves OTLP on one port, over gRPC or HTTP.
///
/// It is an immutable value: every `with` method returns a changed copy.
///
/// ```java
/// var receiver = OtlpReceiver.grpc().withBindHost("0.0.0.0").withTls(Tls.certificate(cert, key));
/// ```
///
/// In a gateway it feeds pipelines, as in `pipeline.from(gateway.receiver(receiver))`, with every signal on the same
/// port. An application that needs no gateway calls [#open] with what is to get the telemetry.
///
/// Unless set otherwise, it serves plaintext to clients on the same host, on port 4317 for gRPC and 4318 for HTTP, and
/// takes requests of up to 64 MiB and 30 seconds, as many at a time as add up to 1/40 of the maximum heap. It reads gzip
/// requests without a setting for it.
public final class OtlpReceiver implements ReceiverFactory {

    private final ReceiverSettings settings;

    private OtlpReceiver(ReceiverSettings settings) {
        this.settings = settings;
    }

    /// A receiver of OTLP/gRPC, on port 4317.
    public static OtlpReceiver grpc() {
        return of(OtlpProtocol.GRPC);
    }

    /// A receiver of OTLP/HTTP with binary protobuf or JSON, on port 4318.
    public static OtlpReceiver http() {
        return of(OtlpProtocol.HTTP);
    }

    /// A receiver of a protocol that is not known until run time, on its default port.
    public static OtlpReceiver of(OtlpProtocol protocol) {
        return new OtlpReceiver(ReceiverSettings.defaults(protocol));
    }

    public OtlpReceiver withPort(int port) {
        return with(draft -> draft.port = port);
    }

    /// Binds any free port, which the running gateway or [OtlpServer] tells.
    public OtlpReceiver withAnyPort() {
        return withPort(0);
    }

    /// Sets the address to bind: `0.0.0.0` or `::` for every interface, and by default `localhost`.
    public OtlpReceiver withBindHost(String host) {
        return with(draft -> draft.bindHost = host);
    }

    /// Serves over TLS. It needs a [certificate][Tls#certificate].
    public OtlpReceiver withTls(Tls tls) {
        return with(draft -> draft.tls = tls);
    }

    /// Sets what to ask of a client's certificate. Anything but [ClientAuth#NONE] needs trust material in the [Tls],
    /// without which the receiver does not start.
    public OtlpReceiver withClientAuth(ClientAuth clientAuth) {
        return with(draft -> draft.clientAuth = clientAuth);
    }

    /// Sets the largest request, after decompression.
    public OtlpReceiver withMaxRequestBytes(int bytes) {
        return with(draft -> draft.maxRequestBytes = bytes);
    }

    /// Sets the longest time a request may take. It caps the deadline of a gRPC client. OTLP/HTTP has none, so there it
    /// bounds how long a request may take to arrive, and then how long it may take to be served.
    public OtlpReceiver withRequestTimeout(Duration timeout) {
        return with(draft -> draft.requestTimeout = timeout);
    }

    /// Sets the most requests in progress at a time, or `0` for no limit. One counts from the moment it begins to
    /// arrive.
    public OtlpReceiver withMaxInFlightRequests(int requests) {
        return with(draft -> draft.maxInFlightRequests = requests);
    }

    /// Sets the most bytes of requests in progress at a time, or `0` for no limit. Bytes count from the moment they
    /// arrive, and those that decompression adds count too. A request that finds no more room is refused, and its
    /// sender may send it again. One that is alone may be larger. The default is 1/40 of the maximum heap.
    public OtlpReceiver withMaxInFlightBytes(long bytes) {
        return with(draft -> draft.maxInFlightBytes = bytes);
    }

    /// Sets the wait to ask of a client that is refused at the limits on requests in flight.
    public OtlpReceiver withRetryAfter(Duration wait) {
        return with(draft -> draft.retryAfter = wait);
    }

    private OtlpReceiver with(Consumer<ReceiverSettings.Draft> change) {
        return new OtlpReceiver(settings.with(change));
    }

    /// Opens a server of its own, outside any gateway.
    ///
    /// ```java
    /// var server = OtlpReceiver.http().open(SignalConsumers.of(Signal.LOGS, this::store));
    /// ```
    ///
    /// @param consumers who gets the telemetry of each signal. That of a signal without a consumer is refused, and its
    ///                  sender may send it again
    /// @throws UncheckedIOException     when the port cannot be bound
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public OtlpServer open(SignalConsumers consumers) {
        return open(ComponentContext.of(type()), consumers);
    }

    /// Opens a server that reports its metrics and spans as `ctx` says.
    ///
    /// @throws UncheckedIOException     when the port cannot be bound
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public OtlpServer open(ComponentContext ctx, SignalConsumers consumers) {
        var server = new ExportServer(ctx, settings, consumers);
        try {
            server.start();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return new OtlpServer(server);
    }

    @Override
    public String type() {
        return "otlp";
    }

    @Override
    public Receiver create(ComponentContext ctx, SignalConsumers consumers) {
        return new Component(new ExportServer(ctx, settings, consumers));
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof OtlpReceiver that && settings.equals(that.settings);
    }

    @Override
    public int hashCode() {
        return settings.hashCode();
    }

    @Override
    public String toString() {
        return "OtlpReceiver(" + settings.protocol() + " " + settings.bindHost() + ":" + settings.port() + ")";
    }

    private record Component(ExportServer server) implements Receiver, NetworkBound {

        @Override
        public void start() throws IOException {
            server.start();
        }

        @Override
        public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
            server.shutdown(budget);
        }

        @Override
        public int port() {
            return server.port();
        }

        @Override
        public String toString() {
            return "OtlpReceiver(" + port() + ")";
        }
    }
}
