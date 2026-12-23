package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.model.ProfilesData;
import io.opentelemetry.sdk.profiles.ProfileExporter;

/// The [SdkExporters] of profiles, which are experimental. They need the alpha profiles artifact of the SDK, which
/// is optional: in one class with the others, they would keep an application without it from loading any.
public final class SdkProfileExporters {

    private SdkProfileExporters() {}

    public static ProfileExporter profiles(TelemetryInput<ProfilesData> input) {
        return new SdkProfileExporter(input);
    }
}
