package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.model.ProfilesData;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.profiles.ProfileExporter;
import io.opentelemetry.sdk.profiles.data.ProfileData;
import java.util.Collection;
import java.util.List;

final class SdkProfileExporter extends InputExporter<ProfilesData> implements ProfileExporter {

    SdkProfileExporter(TelemetryInput<ProfilesData> input) {
        super(input);
    }

    @Override
    public CompletableResultCode export(Collection<ProfileData> profiles) {
        return submit(() -> SdkProfileResolver.batch(List.copyOf(profiles)));
    }
}
