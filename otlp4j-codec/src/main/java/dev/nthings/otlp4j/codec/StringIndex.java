package dev.nthings.otlp4j.codec;

/// Decides which strings of attributes are written as a reference to a table, whose [StringTable] the reader looks them
/// up in.
@FunctionalInterface
interface StringIndex {

    /// For the signals without such a table.
    StringIndex NONE = _ -> -1;

    /// The index of `string` in the table, or a negative number when the string itself is to be written.
    int of(String string);
}
