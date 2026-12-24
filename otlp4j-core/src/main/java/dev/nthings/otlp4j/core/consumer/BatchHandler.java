package dev.nthings.otlp4j.core.consumer;

/// Does something with a batch, for a pipeline that ends in a function. Returning accepts the batch.
@FunctionalInterface
public interface BatchHandler<T> {

    /// Takes one batch. It runs on a virtual thread, so it may block.
    ///
    /// @throws Exception when the batch was not dealt with; its sender may then send it again
    void handle(T batch) throws Exception;
}
