package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.transport.internal.client.ExportClient;
import dev.nthings.otlp4j.transport.internal.client.ExporterSettings;
import dev.nthings.otlp4j.transport.internal.client.SharedClient;
import dev.nthings.otlp4j.transport.internal.queue.ExporterQueue;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/// An exporter that sends telemetry to one OTLP endpoint, over gRPC or HTTP.
///
/// It is an immutable value: every `with` method returns a changed copy.
///
/// ```java
/// var collector = OtlpExporter.grpc("https://collector:4317")
///         .withCompression(Compression.GZIP)
///         .withHeader("api-key", key);
/// ```
///
/// In a gateway or a pipeline it is the end of the line, as in `pipeline.to(collector)`. All signals share the
/// connections to the endpoint, and each has a queue of its own, which acknowledges a payload once it holds it, merges
/// what waits there into larger requests, and sends a request again when its export has failed retryably. A full queue
/// refuses the payload, so its sender keeps it. [#withoutQueue] has the sender wait for the export instead.
///
/// An application that needs no pipeline calls [#open] and exports through the [OtlpClient] it returns.
///
/// Unless set otherwise, it sends plaintext without compression to localhost, on port 4317 for gRPC and 4318 for HTTP.
/// An export takes ten seconds at most, and is attempted again as [RetryPolicy#defaults] says.
public final class OtlpExporter implements ExporterFactory {

    private final ExporterSettings settings;

    private OtlpExporter(ExporterSettings settings) {
        this.settings = settings;
    }

    /// An exporter over OTLP/gRPC, to localhost port 4317.
    public static OtlpExporter grpc() {
        return of(OtlpProtocol.GRPC);
    }

    /// An exporter over OTLP/gRPC.
    ///
    /// @param endpoint a URL, as [#withEndpoint] takes it
    public static OtlpExporter grpc(String endpoint) {
        return grpc().withEndpoint(endpoint);
    }

    /// An exporter over OTLP/HTTP with binary protobuf, to localhost port 4318.
    public static OtlpExporter http() {
        return of(OtlpProtocol.HTTP);
    }

    /// An exporter over OTLP/HTTP with binary protobuf.
    ///
    /// @param endpoint a URL, as [#withEndpoint] takes it
    public static OtlpExporter http(String endpoint) {
        return http().withEndpoint(endpoint);
    }

    /// An exporter over a protocol that is not known until run time, to its default port on localhost.
    public static OtlpExporter of(OtlpProtocol protocol) {
        return new OtlpExporter(ExporterSettings.defaults(protocol));
    }

    /// An exporter set up by the `OTEL_EXPORTER_OTLP_*` environment variables: endpoint, protocol, headers, timeout,
    /// compression, and TLS. The `with` methods change what the variables say.
    ///
    /// @throws IllegalArgumentException when a variable is malformed
    public static OtlpExporter fromEnvironment() {
        return fromEnvironment(System::getenv);
    }

    static OtlpExporter fromEnvironment(UnaryOperator<String> variables) {
        return new OtlpExporter(OtlpEnv.read(variables).toSettings());
    }

    /// Sends to a `scheme://host[:port][/prefix]` URL. `https` trusts the certificates the JVM trusts; [#withTls] sets
    /// others. A URL without a port means 80 or 443, by its scheme, and not the default port of OTLP. The prefix goes
    /// before the OTLP/HTTP request paths, and gRPC ignores it.
    public OtlpExporter withEndpoint(String url) {
        var endpoint = Endpoint.parse(url);
        return with(draft -> {
            draft.host = endpoint.host();
            draft.port = endpoint.port();
            draft.path = endpoint.path();
            draft.tls = endpoint.secure() ? Tls.systemTrust() : Tls.disabled();
        });
    }

    /// Uses `tls`, whatever the scheme of the endpoint was.
    public OtlpExporter withTls(Tls tls) {
        return with(draft -> draft.tls = tls);
    }

    public OtlpExporter withCompression(Compression compression) {
        return with(draft -> draft.compression = compression);
    }

    /// Sets how much time gzip takes to make requests small. It applies once [#withCompression] turns gzip on. The
    /// default is 1, because more takes up to three times as long and saves about a tenth of the bytes.
    ///
    /// @param level from 1 for the fastest to 9 for the smallest requests
    public OtlpExporter withCompressionLevel(int level) {
        return with(draft -> draft.compressionLevel = level);
    }

    /// Adds a header to every request, in place of one with the same name.
    public OtlpExporter withHeader(String name, String value) {
        return withHeaders(Map.of(name, value));
    }

    /// Adds headers to every request, in place of those with the same names.
    public OtlpExporter withHeaders(Map<String, String> headers) {
        return with(draft -> {
            var all = new HashMap<>(draft.headers);
            headers.forEach((name, value) -> all.put(ExporterSettings.lowerCase(name), value));
            draft.headers = all;
        });
    }

    /// Takes headers that change, such as a token that expires, from `supplier`. Every export calls it, and concurrent
    /// exports do so concurrently. Its headers win over the ones set here. When it throws or supplies an invalid header,
    /// the export fails retryably, so a queue holds the telemetry until it is delivered or given up.
    public OtlpExporter withHeaders(Supplier<Map<String, String>> supplier) {
        return with(draft -> draft.headerSupplier = Objects.requireNonNull(supplier, "supplier"));
    }

    /// Passes the named headers of the telemetry's sender, such as a tenant id, on to the destination with every value
    /// they have. They win over the other headers, whose value the destination gets when the sender did not send one.
    /// The queue keeps telemetry with different values of them in separate requests. Replaces the names set before.
    ///
    /// Name a header that carries credentials, such as `authorization`, only for a destination that may hold them.
    public OtlpExporter withForwardedHeaders(String... names) {
        return with(draft -> draft.forwardedHeaders = Set.of(names));
    }

    /// Sets the time an export may take, retries included.
    public OtlpExporter withTimeout(Duration timeout) {
        return withTimeout(timeout, timeout);
    }

    /// Sets the time one attempt may take, and the time the export may take with its retries.
    ///
    /// @param total at least `perAttempt`
    public OtlpExporter withTimeout(Duration perAttempt, Duration total) {
        return with(draft -> {
            draft.attemptTimeout = perAttempt;
            draft.totalTimeout = total;
        });
    }

    /// Sets how often an export is attempted within its timeout. A queue repeats the whole export after that, by its
    /// own policy.
    public OtlpExporter withRetry(RetryPolicy policy) {
        return with(draft -> draft.retry = policy);
    }

    /// Sets the queue each signal has in a gateway. An [OtlpClient] has none.
    public OtlpExporter withQueue(QueuePolicy policy) {
        return with(draft -> draft.queue = Objects.requireNonNull(policy, "policy"));
    }

    /// Exports without a queue, so that a sender waits for the export and is told of its failure.
    public OtlpExporter withoutQueue() {
        return with(draft -> draft.queue = null);
    }

    /// Sets the largest request, before and after compression. The default is 64 MiB.
    public OtlpExporter withMaxRequestBytes(long bytes) {
        return with(draft -> draft.maxRequestBytes = bytes);
    }

    /// Sets the largest response, after decompression. The default is 4 MiB.
    public OtlpExporter withMaxResponseBytes(long bytes) {
        return with(draft -> draft.maxResponseBytes = bytes);
    }

    private OtlpExporter with(Consumer<ExporterSettings.Draft> change) {
        return new OtlpExporter(settings.with(change));
    }

    /// Where it sends to, as a URL.
    public String endpoint() {
        return settings.endpoint();
    }

    /// Opens a client of its own for the endpoint, outside any gateway.
    ///
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public OtlpClient open() {
        return open(ComponentContext.of(type()));
    }

    /// Opens a client that reports its metrics and spans as `ctx` says.
    ///
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public OtlpClient open(ComponentContext ctx) {
        var client = new ExportClient(ctx, settings);
        client.start();
        return new OtlpClient(client);
    }

    @Override
    public String type() {
        return "otlp";
    }

    @Override
    public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
        var exporter = ctx.shared(() -> new SharedClient(new ExportClient(ctx, settings))).forSignal(signal);
        return settings.queue() == null
                ? exporter
                : ExporterQueue.inFrontOf(exporter, ctx, signal, settings.queue(), settings);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof OtlpExporter that && settings.equals(that.settings);
    }

    @Override
    public int hashCode() {
        return settings.hashCode();
    }

    /// The protocol and the endpoint. The headers are left out, because they can carry credentials.
    @Override
    public String toString() {
        return "OtlpExporter(" + settings.protocol() + " " + endpoint() + ")";
    }
}
