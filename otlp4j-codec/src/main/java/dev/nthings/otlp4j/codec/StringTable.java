package dev.nthings.otlp4j.codec;

import org.jspecify.annotations.Nullable;

/// The strings that attributes refer to by index instead of containing them.
@FunctionalInterface
interface StringTable {

    /// For the signals without such a table. OTLP has them read a reference to one as absent.
    StringTable NONE = _ -> null;

    /// The string at `index`, or null for a reference that is to be read as absent.
    @Nullable String get(int index);
}
