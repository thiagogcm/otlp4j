package dev.nthings.otlp4j.transport.internal;

import com.linecorp.armeria.common.HttpHeaders;
import com.linecorp.armeria.server.ServiceRequestContext;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.RequestContext;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import io.grpc.Metadata;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/// Opens the [RequestContext] of one received OTLP request: its client headers as metadata, the
/// request's timeout as the deadline, and the request's own cancellation as the cancellation source.
/// The caller closes the context once the response is settled.
final class ReceiverContexts {

    private static final Duration DEFAULT_BUDGET = OtlpReceiverConfig.DEFAULT_MAX_CLIENT_TIMEOUT;

    private ReceiverContexts() {}

    /// The context of an OTLP/HTTP request.
    static RequestContext http(ServiceRequestContext request, Clock clock) {
        return open(metadata(request.request().headers()), request, clock);
    }

    /// The context of an OTLP/gRPC call whose headers are `metadata`.
    static RequestContext grpc(Metadata metadata, ServiceRequestContext request, Clock clock) {
        return open(metadata(metadata), request, clock);
    }

    private static RequestContext open(ClientMetadata metadata, ServiceRequestContext request, Clock clock) {
        Objects.requireNonNull(clock, "clock");
        var timeoutMillis = request.requestTimeoutMillis();
        var budget = timeoutMillis <= 0 ? DEFAULT_BUDGET : Duration.ofMillis(timeoutMillis);
        return RequestContext.open(metadata, Deadline.after(budget, clock), clock, request.whenRequestCancelling());
    }

    private static ClientMetadata metadata(HttpHeaders headers) {
        var values = new LinkedHashMap<String, List<String>>();
        headers.forEach((name, value) -> {
            var key = name.toString();
            if (!key.startsWith(":")) {
                values.computeIfAbsent(key.toLowerCase(Locale.ROOT), ignored -> new ArrayList<>()).add(value);
            }
        });
        return new ClientMetadata(Optional.empty(), values);
    }

    private static ClientMetadata metadata(Metadata metadata) {
        var values = new LinkedHashMap<String, List<String>>();
        for (var key : metadata.keys()) {
            if (key.startsWith(":") || key.endsWith(Metadata.BINARY_HEADER_SUFFIX)) {
                continue;
            }
            var all = metadata.getAll(Metadata.Key.of(key, Metadata.ASCII_STRING_MARSHALLER));
            if (all != null) {
                var list = new ArrayList<String>();
                all.forEach(list::add);
                values.put(key, list);
            }
        }
        // ClientMetadata takes immutable copies of the map and its lists.
        return new ClientMetadata(Optional.empty(), values);
    }
}
