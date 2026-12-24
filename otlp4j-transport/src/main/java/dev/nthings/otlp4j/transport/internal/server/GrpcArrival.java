package dev.nthings.otlp4j.transport.internal.server;

import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.ServerStreamTracer;
import java.util.function.LongConsumer;

/// Follows the message of a call while it arrives. grpc-java shows a call its message only once all of it is there,
/// and tells nobody but a tracer how much there is before that.
final class GrpcArrival extends ServerStreamTracer {

    static final Factory FACTORY = new Factory() {
        @Override
        public ServerStreamTracer newServerStreamTracer(String fullMethodName, Metadata headers) {
            return new GrpcArrival();
        }
    };

    private static final Context.Key<GrpcArrival> CURRENT = Context.key("otlp4j-arrival");

    private volatile LongConsumer listener = _ -> {};
    /// Changed by the connection's event loop alone.
    private long received;

    private GrpcArrival() {}

    /// The arrival of the call that is being started.
    static GrpcArrival current() {
        return CURRENT.get();
    }

    /// Has `listener` told the bytes that have arrived so far, each time that some do. Set it before the call requests
    /// its message, or it misses the first ones.
    void onBytes(LongConsumer listener) {
        this.listener = listener;
    }

    @Override
    public Context filterContext(Context context) {
        return context.withValue(CURRENT, this);
    }

    @Override
    public void inboundWireSize(long bytes) {
        received += bytes;
        listener.accept(received);
    }
}
