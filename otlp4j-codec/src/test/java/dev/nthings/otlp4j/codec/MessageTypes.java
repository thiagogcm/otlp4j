package dev.nthings.otlp4j.codec;

import com.google.protobuf.Descriptors.Descriptor;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import java.util.LinkedHashMap;
import java.util.Map;

/// Finds the [MessageType] that stands for a generated message.
final class MessageTypes {

    /// Every message that an export request can contain, the requests included.
    private static final Map<Descriptor, MessageType> ALL = new LinkedHashMap<>();

    static {
        add(ExportTraceServiceRequest.getDescriptor(), OtlpMessages.TRACES);
        add(ExportMetricsServiceRequest.getDescriptor(), OtlpMessages.METRICS);
        add(ExportLogsServiceRequest.getDescriptor(), OtlpMessages.LOGS);
        add(ExportProfilesServiceRequest.getDescriptor(), OtlpMessages.PROFILES);
    }

    private MessageTypes() {}

    static MessageType of(Descriptor generated) {
        return ALL.get(generated);
    }

    private static void add(Descriptor generated, MessageType type) {
        if (ALL.putIfAbsent(generated, type) != null) {
            return;
        }
        for (var field : type.fields()) {
            var message = field.message();
            if (message != null) {
                add(generated.findFieldByNumber(field.number()).getMessageType(), message);
            }
        }
    }
}
