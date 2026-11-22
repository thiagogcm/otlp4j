package dev.nthings.otlp4j.transport.internal;

import com.google.protobuf.MessageLite;
import com.linecorp.armeria.server.ServiceRequestContext;
import dev.nthings.otlp4j.codec.DeliveryResultStatuses;
import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import io.grpc.MethodDescriptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServiceDescriptor;
import io.grpc.Status;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import io.opentelemetry.proto.collector.profiles.v1development.ProfilesServiceGrpc;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CompletionStage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Builds the four OTLP collector gRPC services that decode OTLP requests and dispatch to per-signal
/// handlers, registered on the Armeria server through `GrpcService`.
///
/// The [DeliveryResult] to gRPC status contract drives client retries consistently:
///
/// - [DeliveryResult.Accepted] / [DeliveryResult.Partial] map to a normal OTLP response with the
///   appropriate `partial_success`.
/// - An admission rejection maps to `UNAVAILABLE` with the description `receiver at capacity` and a
///   `grpc-retry-pushback-ms` trailer built from the admission hint. It is never
///   `RESOURCE_EXHAUSTED`, which the transport reserves for the oversized-message path (enforced by
///   the `GrpcService` builder's max request message length, separate from admission).
/// - A retryable [DeliveryResult.Rejected] maps to `UNAVAILABLE` with the rejection's own pushback
///   hint; a permanent one maps to `INTERNAL`, or to `INVALID_ARGUMENT` when the request itself is
///   invalid.
/// - A synchronous or asynchronous dispatcher failure is classified like any other unclassified
///   failure (see [WireFailures]): `UNAVAILABLE` unless the payload was undecodable, so the sender
///   retries instead of dropping data over a fault that may be transient.
/// - A profiles request naming a development version this server cannot read maps to
///   `INVALID_ARGUMENT` before it is decoded.
///
/// A `cause`, when present, is attached as the status cause regardless of retryability.
final class GrpcServiceAdapters {

    private static final Logger log = LoggerFactory.getLogger(GrpcServiceAdapters.class);

    private GrpcServiceAdapters() {}

    /// Creates the four OTLP collector services of receiver `id`, each bound to the shared dispatch seam
    /// and gated by the shared admission control.
    ///
    /// @param id        the receiver the services' failures are attributed to
    /// @param dispatch  the per-signal dispatch seam
    /// @param admission the shared admission control
    /// @param clock     the clock request deadlines are measured on
    /// @return the four OTLP collector services; the profiles service first checks the development
    ///     version of each request
    static List<ServerServiceDefinition> create(
            ComponentId id, PayloadDispatch dispatch, AdmissionControl admission, Clock clock) {
        return List.of(
                service(TraceServiceGrpc.getServiceDescriptor(), TraceServiceGrpc.getExportMethod(),
                        SignalCodec.TRACES, id, dispatch, admission, clock),
                service(MetricsServiceGrpc.getServiceDescriptor(), MetricsServiceGrpc.getExportMethod(),
                        SignalCodec.METRICS, id, dispatch, admission, clock),
                service(LogsServiceGrpc.getServiceDescriptor(), LogsServiceGrpc.getExportMethod(),
                        SignalCodec.LOGS, id, dispatch, admission, clock),
                ServerInterceptors.intercept(
                        service(ProfilesServiceGrpc.getServiceDescriptor(), ProfilesServiceGrpc.getExportMethod(),
                                SignalCodec.PROFILES, id, dispatch, admission, clock),
                        ProfilesDevelopmentVersion.grpcInterceptor()));
    }

    /// The service whose one unary `export` method dispatches each request as a payload of `codec`'s
    /// signal.
    private static <T, REQ extends MessageLite, RESP extends MessageLite> ServerServiceDefinition service(
            ServiceDescriptor descriptor,
            MethodDescriptor<REQ, RESP> export,
            SignalCodec<T, REQ, RESP> codec,
            ComponentId id,
            PayloadDispatch dispatch,
            AdmissionControl admission,
            Clock clock) {
        var provenance = new Provenance(id, ComponentKind.RECEIVER, codec.descriptor());
        return ServerServiceDefinition.builder(descriptor)
                .addMethod(export, ServerCalls.asyncUnaryCall((request, observer) ->
                        export(request, observer, codec, provenance, dispatch, admission, clock)))
                .build();
    }

    /// Dispatches one request under a request context closed once the dispatch settles, holding an
    /// admission permit for the request's decoded size until then. At capacity the request is
    /// rejected with `UNAVAILABLE` "receiver at capacity" (plus a pushback trailer when configured). A
    /// failure, synchronous or asynchronous, is classified by [WireFailures].
    private static <T, REQ extends MessageLite, RESP extends MessageLite> void export(
            REQ request,
            StreamObserver<RESP> observer,
            SignalCodec<T, REQ, RESP> codec,
            Provenance provenance,
            PayloadDispatch dispatch,
            AdmissionControl admission,
            Clock clock) {
        // Lazy sizing: getSerializedSize walks the whole message, so it runs only when a limit is
        // configured.
        var permit = admission.tryAcquire(request::getSerializedSize);
        if (permit == null) {
            observer.onError(atCapacity(admission));
            return;
        }
        var context = ReceiverContexts.grpc(RequestMetadata.current(), ServiceRequestContext.current(), clock);
        CompletionStage<DeliveryResult> stage;
        try {
            stage = dispatch.dispatch(context, PayloadWire.proto(codec, request));
        } catch (Throwable e) {
            context.close();
            permit.close();
            if (e instanceof Error fatal) {
                throw fatal;
            }
            reject(observer, WireFailures.rejection(e, provenance));
            return;
        }
        stage.whenComplete((result, error) -> {
            context.close();
            permit.close();
            if (error != null) {
                reject(observer, WireFailures.rejection(error, provenance));
            } else if (result instanceof DeliveryResult.Rejected rejected) {
                reject(observer, rejected);
            } else {
                respond(observer, codec.deliveryResponse(result));
            }
        });
    }

    private static <RESP> void respond(StreamObserver<RESP> observer, RESP response) {
        try {
            observer.onNext(response);
            observer.onCompleted();
        } catch (RuntimeException e) {
            observer.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
        }
    }

    /// `UNAVAILABLE` for a request rejected at admission, carrying the configured pushback hint.
    private static Throwable atCapacity(AdmissionControl admission) {
        log.warn("receiver at capacity ({} requests / {} bytes in flight); responding with gRPC UNAVAILABLE",
                admission.inFlightRequests(), admission.inFlightBytes());
        return Status.UNAVAILABLE
                .withDescription("receiver at capacity")
                .asRuntimeException(GrpcPushback.pushbackTrailers(admission.retryAfterHint()));
    }

    private static Status status(DeliveryResult.Rejected rejected) {
        if (DeliveryResultStatuses.isRetryable(rejected)) {
            return Status.UNAVAILABLE;
        }
        return DeliveryResultStatuses.isInvalidRequest(rejected) ? Status.INVALID_ARGUMENT : Status.INTERNAL;
    }

    /// Renders a whole-payload rejection as the gRPC error its disposition and hint call for.
    private static <RESP> void reject(StreamObserver<RESP> observer, DeliveryResult.Rejected rejected) {
        var status = status(rejected);
        if (rejected.cause() != null) {
            status = status.withCause(rejected.cause());
        }
        log.warn("dispatcher rejected the whole batch; responding with gRPC {}: {}",
                status.getCode(), rejected.message());
        observer.onError(status.withDescription(rejected.message())
                .asRuntimeException(GrpcPushback.pushbackTrailers(rejected.retryAfter())));
    }
}
