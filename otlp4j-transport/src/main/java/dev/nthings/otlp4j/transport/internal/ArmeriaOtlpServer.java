package dev.nthings.otlp4j.transport.internal;

import com.linecorp.armeria.common.grpc.GrpcSerializationFormats;
import com.linecorp.armeria.common.util.EventLoopGroups;
import com.linecorp.armeria.common.util.ThreadFactories;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.grpc.GrpcService;
import com.linecorp.armeria.server.grpc.GrpcTimeoutPolicy;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.Tls;
import dev.nthings.otlp4j.transport.internal.AdmissionControl;
import io.netty.channel.EventLoopGroup;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// The consolidated OTLP implementation of the wire server contract, built on one Armeria [Server].
///
/// One server serves OTLP/gRPC, OTLP/HTTP, or both from a single port, chosen by the protocol set.
/// The gRPC side registers the four OTLP collector services through `GrpcService`; the HTTP side
/// registers the four per-signal `/v1/...` routes as POST-only services. Both share one
/// [AdmissionControl] so the in-flight caps and the throttle hint behave identically across protocols.
/// [Tls] selects the server credentials: [Tls.Disabled] binds plaintext, [Tls.Custom] and
/// [Tls.Inline] supply the certificate and key, and [Tls.SystemTrust] is rejected as a server has no
/// certificate of its own. The oversize path differs by protocol: gRPC
/// enforces the decoded-message cap through the `GrpcService` builder (`RESOURCE_EXHAUSTED`), while
/// HTTP enforces it in the request mapping (`413`).
public final class ArmeriaOtlpServer {

    private static final Logger log = LoggerFactory.getLogger(ArmeriaOtlpServer.class);

    /// The build-time graceful-shutdown drain window. The SPI drain deadline supplied to
    /// [#shutdown(Duration)] bounds the returned stage; this window bounds how long Armeria itself
    /// waits for in-flight requests to complete before it aborts them.
    private static final Duration DRAIN_WINDOW = Duration.ofSeconds(30);

    /// The graceful-shutdown quiet period. A non-zero quiet period is what makes Armeria install its
    /// real graceful-shutdown tracker: `stop()` then waits for in-flight requests to complete (and for
    /// this idle window to pass with no new request) before it tears connections down, up to
    /// [#DRAIN_WINDOW]. A zero quiet period disables the tracker and aborts in-flight requests at once,
    /// which would drop telemetry on every rolling restart, so the quiet period is kept non-zero.
    private static final Duration QUIET_PERIOD = Duration.ofSeconds(1);

    /// The longest the accept loop may take to end once told to; it has no work left by then.
    private static final Duration ACCEPT_LOOP_STOP_LIMIT = Duration.ofSeconds(15);

    private record HttpRoute(SignalCodec<?, ?, ?> codec, String path, UnaryOperator<HttpService> guard) {}

    private static final List<HttpRoute> HTTP_ROUTES = List.of(
            new HttpRoute(SignalCodec.TRACES, OtlpHttpPaths.TRACES_PATH, UnaryOperator.identity()),
            new HttpRoute(SignalCodec.METRICS, OtlpHttpPaths.METRICS_PATH, UnaryOperator.identity()),
            new HttpRoute(SignalCodec.LOGS, OtlpHttpPaths.LOGS_PATH, UnaryOperator.identity()),
            new HttpRoute(SignalCodec.PROFILES, OtlpHttpPaths.PROFILES_PATH, ProfilesDevelopmentVersion::guard));

    private final ComponentId id;
    private final OtlpReceiverConfig config;
    private final PayloadDispatch dispatch;
    private final GatewayMetrics telemetry;
    private final Clock clock;

    private @Nullable Server server;
    private @Nullable CompletionStage<Void> shutdownStage;
    private volatile @Nullable AdmissionControl admission;

    /// Full constructor. The client-certificate authentication mode (enforced mutual TLS) is carried on
    /// the `config`, so a graph-built server honours it just as a fluent-built one does.
    ///
    /// @param id        the receiver the server's instruments are attributed to
    /// @param config    the transport config (its [OtlpReceiverConfig#clientAuth] selects mutual TLS)
    /// @param dispatch  the per-signal dispatch seam
    /// @param telemetry the self-observability registry for admission health
    /// @param clock     the clock request deadlines are measured on
    public ArmeriaOtlpServer(ComponentId id, OtlpReceiverConfig config, PayloadDispatch dispatch,
            GatewayMetrics telemetry, Clock clock) {
        this.id = id;
        this.config = config;
        this.dispatch = dispatch;
        this.telemetry = telemetry;
        this.clock = clock;
    }

    /// Binds and starts the server. A call after a successful start does nothing; a call after
    /// shutdown has begun throws.
    ///
    /// @throws IOException when the server cannot start
    public synchronized void start() throws IOException {
        if (shutdownStage != null) {
            throw new IllegalStateException("server is already stopped");
        }
        if (server != null) {
            return;
        }
        var address = Transports.bindAddress(config.bindHost(), config.port());
        var sb = Server.builder();
        if (config.tls() instanceof Tls.Disabled) {
            sb.http(address);
        } else {
            sb.https(address);
            ArmeriaTls.applyServer(sb, config.tls(), config.clientAuth());
        }
        // Leave the server-level wire request-length limit unbounded so the gRPC and HTTP caps stay
        // decoupled: gRPC enforces its decoded-message cap through the GrpcService message-length cap,
        // so an oversize gRPC message maps cleanly to RESOURCE_EXHAUSTED. The HTTP routes below instead
        // carry their own per-route wire cap, so an oversize HTTP body is rejected at the framing layer
        // before Armeria aggregates it into heap, rather than after.
        sb.maxRequestLength(0);
        sb.gracefulShutdownTimeout(QUIET_PERIOD, DRAIN_WINDOW);
        sb.bossGroupFactory(ArmeriaOtlpServer::acceptLoop);

        var admissionControl = AdmissionControl.of(config, telemetry, id);
        this.admission = admissionControl;

        if (config.protocols().contains(OtlpProtocol.GRPC)) {
            var grpc = GrpcService.builder()
                    // OTLP/gRPC messages are always protobuf. Armeria's JSON formats would generate a class
                    // for every message type at startup, which a native image cannot do.
                    .supportedSerializationFormats(
                            GrpcSerializationFormats.PROTO,
                            GrpcSerializationFormats.PROTO_WEB,
                            GrpcSerializationFormats.PROTO_WEB_TEXT)
                    .maxRequestMessageLength(config.maxInboundMessageSizeBytes())
                    .maxResponseMessageLength(config.maxInboundMessageSizeBytes())
                    .intercept(RequestMetadata.interceptor())
                    // A client picks its own deadline through grpc-timeout, and omitting it means no
                    // deadline at all. Bound both so an untrusted client cannot hold a request open.
                    .timeoutPolicy(GrpcTimeoutPolicy.useGrpcTimeoutHeader(config.maxClientTimeout()))
                    // Invoke the OTLP service methods, and decode request messages, on Armeria's
                    // blocking-task executor rather than the I/O event loop, so neither a blocking
                    // SignalConsumer nor a large protobuf parse can stall the shared event loop and
                    // every other connection multiplexed onto it.
                    .useBlockingTaskExecutor(true);
            GrpcServiceAdapters.create(id, dispatch, admissionControl, clock).forEach(grpc::addService);
            sb.service(grpc.build());
        }
        if (config.protocols().contains(OtlpProtocol.HTTP_PROTOBUF)) {
            // Cap the wire request length on each HTTP route at the decoded-size limit, so Armeria
            // rejects an oversize body at the framing layer before aggregating it into heap. A gzip
            // body is bounded here by its compressed size (never larger than the decoded size it must
            // stay under), and the decoded-size inflation cap in the request mapping still applies.
            var wireCap = (long) config.maxInboundMessageSizeBytes();
            for (var route : HTTP_ROUTES) {
                sb.route().post(route.path())
                        .maxRequestLength(wireCap)
                        .build(route.guard().apply(HttpProtocolMapping.service(
                                id,
                                route.codec(),
                                dispatch,
                                config.maxInboundMessageSizeBytes(),
                                admissionControl,
                                clock)));
            }
        }

        Server built = null;
        try {
            built = sb.build();
            built.start().join();
        } catch (CompletionException e) {
            closeAfterFailedStart(admissionControl, built);
            var cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IOException("failed to start OTLP Armeria server", cause);
        } catch (RuntimeException | Error failure) {
            closeAfterFailedStart(admissionControl, built);
            throw failure;
        }
        this.server = built;
        log.info("OTLP Armeria server ({}) listening on port {}", config.protocols(), built.activeLocalPort());
    }

    /// The event loop that accepts connections. Armeria ends it last, after the port is closed and every
    /// connection is gone, so it needs no quiet period of its own: Netty's default would only add two
    /// idle seconds to every stop.
    private static EventLoopGroup acceptLoop(String threadName) {
        return EventLoopGroups.builder()
                .numThreads(1)
                .threadFactory(ThreadFactories.newEventLoopThreadFactory(threadName, false))
                .gracefulShutdown(Duration.ZERO, ACCEPT_LOOP_STOP_LIMIT)
                .build();
    }

    private static void closeAfterFailedStart(AdmissionControl admissionControl, @Nullable Server built) {
        admissionControl.close();
        if (built != null) {
            built.closeAsync();
        }
    }

    /// Whether the server has started and shutdown has not begun.
    ///
    /// @return true while the server is serving
    public synchronized boolean isStarted() {
        return server != null && shutdownStage == null;
    }

    public synchronized int port() {
        return server == null ? 0 : server.activeLocalPort();
    }

    /// Drains the server within its configured window. A caller timeout remains observable while
    /// Armeria finishes cleanup; it does not mutate or cancel Armeria's own stop future.
    public synchronized CompletionStage<Void> shutdown(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        if (shutdownStage != null) {
            return shutdownStage;
        }
        var current = server;
        if (current == null) {
            shutdownStage = CompletableFuture.completedStage(null);
            return shutdownStage;
        }
        closeAdmission();
        shutdownStage = current.stop().thenApply(ignored -> (Void) null)
                .orTimeout(TimeUnit.NANOSECONDS.convert(timeout), TimeUnit.NANOSECONDS)
                .minimalCompletionStage();
        return shutdownStage;
    }

    /// Closes the admission control (idempotent) so its in-flight gauge registrations are released on
    /// shutdown; a null admission (server never started) is a no-op.
    private void closeAdmission() {
        var current = admission;
        if (current != null) {
            current.close();
        }
    }
}
