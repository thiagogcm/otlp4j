package dev.nthings.otlp4j.transport;

/// How an exporter compresses its requests. A receiver has no such setting: it reads gzip requests whenever a
/// client sends them, and its responses are too small to compress.
public enum Compression {

    NONE, GZIP
}
