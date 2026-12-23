package dev.nthings.otlp4j.codec;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.RoutingMetadata;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.TracesData;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceResponse;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/// Binds one [SignalDescriptor] to its proto marshalling: decode, encode, delivery-result
/// interpretation, delivery-result response building, and byte-level parse. Aggregates the existing
/// per-signal mapper statics behind a [SignalDescriptor]-keyed value so transports dispatch once
/// instead of four times.
///
/// Internal. Proto types appear here; `otlp4j-proto` is qualified-exported only to codec and the two
/// transports, so this surface stays usable only by bundled transports. Never referenced from
/// `otlp4j-model`.
///
/// @param <T>    the domain batch type
/// @param <REQ>  the signal's proto export-request message
/// @param <RESP> the signal's proto export-response message
public final class SignalCodec<T, REQ extends MessageLite, RESP extends MessageLite> {

    /// Trace marshalling.
    public static final SignalCodec<TracesData, ExportTraceServiceRequest, ExportTraceServiceResponse> TRACES =
            new SignalCodec<>(SignalDescriptor.TRACES,
                    TraceMapper::toDomain, TraceMapper::toProto, TraceMapper::itemCount,
                    TraceMapper::protoResourceAttributes,
                    TraceMapper::deliveryResult, DeliveryResultResponses::traces,
                    ExportTraceServiceRequest::parseFrom, ExportTraceServiceResponse::parseFrom,
                    ExportTraceServiceRequest::getDescriptor, "rejectedSpans", true);

    /// Metrics marshalling.
    public static final SignalCodec<MetricsData, ExportMetricsServiceRequest, ExportMetricsServiceResponse> METRICS =
            new SignalCodec<>(SignalDescriptor.METRICS,
                    MetricsMapper::toDomain, MetricsMapper::toProto, MetricsMapper::itemCount,
                    MetricsMapper::protoResourceAttributes,
                    MetricsMapper::deliveryResult, DeliveryResultResponses::metrics,
                    ExportMetricsServiceRequest::parseFrom, ExportMetricsServiceResponse::parseFrom,
                    ExportMetricsServiceRequest::getDescriptor, "rejectedDataPoints", true);

    /// Logs marshalling.
    public static final SignalCodec<LogsData, ExportLogsServiceRequest, ExportLogsServiceResponse> LOGS =
            new SignalCodec<>(SignalDescriptor.LOGS,
                    LogsMapper::toDomain, LogsMapper::toProto, LogsMapper::itemCount,
                    LogsMapper::protoResourceAttributes,
                    LogsMapper::deliveryResult, DeliveryResultResponses::logs,
                    ExportLogsServiceRequest::parseFrom, ExportLogsServiceResponse::parseFrom,
                    ExportLogsServiceRequest::getDescriptor, "rejectedLogRecords", true);

    /// Profiles marshalling (development signal).
    public static final SignalCodec<ProfilesData, ExportProfilesServiceRequest, ExportProfilesServiceResponse> PROFILES =
            new SignalCodec<>(SignalDescriptor.PROFILES,
                    ProfilesMapper::toDomain, ProfilesMapper::toProto, ProfilesMapper::itemCount,
                    ProfilesMapper::protoResourceAttributes,
                    ProfilesMapper::deliveryResult, DeliveryResultResponses::profiles,
                    ExportProfilesServiceRequest::parseFrom, ExportProfilesServiceResponse::parseFrom,
                    ExportProfilesServiceRequest::getDescriptor, "rejectedProfiles", false);

    private static final List<SignalCodec<?, ?, ?>> VALUES = List.of(TRACES, METRICS, LOGS, PROFILES);

    private final SignalDescriptor<T> descriptor;
    private final Function<REQ, T> toDomain;
    private final Function<T, REQ> toProto;
    private final ToLongFunction<REQ> protoItemCount;
    private final Function<REQ, List<Attributes>> protoResourceAttributes;
    private final BiFunction<RESP, Provenance, DeliveryResult> deliveryResult;
    private final Function<DeliveryResult, RESP> deliveryResponse;
    private final Parse<REQ> parseRequest;
    private final Parse<RESP> parseResponse;
    private final Supplier<Descriptor> requestType;
    private final String rejectedItems;
    private final boolean requestsConcatenate;

    private SignalCodec(SignalDescriptor<T> descriptor,
                        Function<REQ, T> toDomain, Function<T, REQ> toProto,
                        ToLongFunction<REQ> protoItemCount,
                        Function<REQ, List<Attributes>> protoResourceAttributes,
                        BiFunction<RESP, Provenance, DeliveryResult> deliveryResult,
                        Function<DeliveryResult, RESP> deliveryResponse,
                        Parse<REQ> parseRequest, Parse<RESP> parseResponse,
                        Supplier<Descriptor> requestType, String rejectedItems,
                        boolean requestsConcatenate) {
        this.descriptor = descriptor;
        this.toDomain = toDomain;
        this.toProto = toProto;
        this.protoItemCount = protoItemCount;
        this.protoResourceAttributes = protoResourceAttributes;
        this.deliveryResult = deliveryResult;
        this.deliveryResponse = deliveryResponse;
        this.parseRequest = parseRequest;
        this.parseResponse = parseResponse;
        this.requestType = requestType;
        this.rejectedItems = rejectedItems;
        this.requestsConcatenate = requestsConcatenate;
    }

    /// The signal descriptor this codec marshals.
    ///
    /// @return the signal descriptor
    public SignalDescriptor<T> descriptor() {
        return descriptor;
    }

    /// Decodes a proto export request into its domain batch.
    public T toDomain(REQ request) {
        return toDomain.apply(request);
    }

    /// Encodes a domain batch into its proto export request.
    public REQ toProto(T batch) {
        return toProto.apply(batch);
    }

    /// Wraps a decoded proto export request as a pass-through [Payload] that materialises the
    /// domain only on demand.
    ///
    /// @param request the proto export request
    /// @return a proto-backed payload
    public Payload<T> proto(REQ request) {
        return new ProtoRequestPayload<>(this, request);
    }

    /// Wraps a domain batch as a [Payload] that materialises the proto export request only on
    /// demand.
    ///
    /// @param batch the domain batch
    /// @return a domain-backed payload
    public Payload<T> domain(T batch) {
        return new DomainRequestPayload<>(this, batch);
    }

    /// Counts OTLP items (spans / data points / log records / profiles) in a proto export request by
    /// walking the message, without decoding it to the domain. Agrees with the domain item count
    /// [SignalDescriptor#itemCount] for the same telemetry.
    ///
    /// @param request the proto export request
    /// @return the item count
    public long protoItemCount(REQ request) {
        return protoItemCount.applyAsLong(request);
    }

    /// Builds the proto-free routing surface for a domain batch by reading only its resource wrappers.
    /// No proto request is materialised. Backs [DomainRequestPayload]'s `ROUTING_METADATA` view.
    ///
    /// @param batch the domain batch
    /// @return the routing metadata
    RoutingMetadata routingMetadata(T batch) {
        return descriptor.routingMetadata(batch);
    }

    /// Builds the proto-free routing surface for a proto export request by converting only its
    /// top-level resource attribute lists. Spans, data points, log records, and profiles are never
    /// decoded, so no domain batch is materialised. Backs [ProtoRequestPayload]'s `ROUTING_METADATA`
    /// view.
    ///
    /// @param request the proto export request
    /// @return the routing metadata
    RoutingMetadata protoRoutingMetadata(REQ request) {
        return RoutingMetadata.of(protoResourceAttributes.apply(request));
    }

    /// Interprets a proto export response as a [DeliveryResult] attributed to `provenance`.
    ///
    /// @param response   the proto export response
    /// @param provenance the provenance to attribute the result to
    /// @return the delivery result
    public DeliveryResult deliveryResult(RESP response, Provenance provenance) {
        return deliveryResult.apply(response, provenance);
    }

    /// Builds the proto export response for a [DeliveryResult].
    ///
    /// @param r the delivery result
    /// @return the proto export response
    public RESP deliveryResponse(DeliveryResult r) {
        return deliveryResponse.apply(r);
    }

    /// Parses a proto export request from its wire bytes.
    public REQ parseRequest(byte[] bytes) throws InvalidProtocolBufferException {
        return parseRequest.parse(bytes);
    }

    /// Parses a proto export request from its wire bytes in either encoding.
    ///
    /// @param bytes    the encoded request
    /// @param encoding the encoding of `bytes`
    /// @return the request
    /// @throws InvalidProtocolBufferException when `bytes` is not an export request in that encoding
    public REQ parseRequest(byte[] bytes, WireEncoding encoding) throws InvalidProtocolBufferException {
        return parseRequest(switch (encoding) {
            case PROTOBUF -> bytes;
            case JSON -> JsonRequests.toProtobuf(bytes, requestType.get());
        });
    }

    /// Encodes the export response for a [DeliveryResult].
    ///
    /// @param result   the delivery result
    /// @param encoding the encoding of the request that the response answers
    /// @return the encoded response
    public byte[] encodeResponse(DeliveryResult result, WireEncoding encoding) {
        return switch (encoding) {
            case PROTOBUF -> deliveryResponse(result).toByteArray();
            case JSON -> JsonResponses.export(result, rejectedItems);
        };
    }

    /// Parses a proto export response from its wire bytes.
    public RESP parseResponse(byte[] bytes) throws InvalidProtocolBufferException {
        return parseResponse.parse(bytes);
    }

    /// Whether appending one encoded export request to another yields the request holding the resource
    /// groups of both. Protobuf defines that for a message made of repeated fields, which the requests of
    /// traces, metrics and logs are. The resource groups of a profiles request refer to a dictionary of
    /// their own request, so those requests do not concatenate.
    ///
    /// @return true when encoded requests of this signal can be concatenated
    boolean requestsConcatenate() {
        return requestsConcatenate;
    }

    /// The four codecs, in wire order (traces, metrics, logs, profiles).
    public static List<SignalCodec<?, ?, ?>> values() {
        return VALUES;
    }

    /// The codec whose descriptor equals `descriptor`, a four-way match over [#values()], typed so a
    /// caller can build the descriptor's payload without naming a proto type.
    ///
    /// @param descriptor the signal descriptor to look up
    /// @param <T>        the domain batch type
    /// @return the matching codec
    /// @throws IllegalArgumentException if `descriptor` is null or has no codec
    @SuppressWarnings("unchecked")
    public static <T> SignalCodec<T, ?, ?> forDescriptor(SignalDescriptor<T> descriptor) {
        if (descriptor == null) {
            throw new IllegalArgumentException("descriptor must be non-null");
        }
        for (var codec : VALUES) {
            if (codec.descriptor() == descriptor) {
                return (SignalCodec<T, ?, ?>) codec;
            }
        }
        throw new IllegalArgumentException("no codec for descriptor: " + descriptor);
    }

    /// Byte-level proto parse that surfaces the checked protobuf exception. Codec-local so no
    /// transport type leaks in.
    @FunctionalInterface
    public interface Parse<M> {
        M parse(byte[] bytes) throws InvalidProtocolBufferException;
    }
}
