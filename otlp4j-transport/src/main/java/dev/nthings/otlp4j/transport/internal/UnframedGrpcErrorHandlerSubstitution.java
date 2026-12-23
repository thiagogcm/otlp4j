package dev.nthings.otlp4j.transport.internal;

import com.linecorp.armeria.server.grpc.UnframedGrpcErrorHandler;
import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;

/// Lets a GraalVM native image create a `GrpcService`; the JVM ignores this type.
///
/// Every Armeria `GrpcService` builder prepares the JSON error handler of its HTTP/JSON transcoding,
/// whether or not transcoding is on, and that handler generates classes as it loads. A native image
/// cannot define classes at run time, so without this the receiver fails to start. OTLP does not use
/// transcoding, so the plain-text handler takes its place and is never called.
@TargetClass(UnframedGrpcErrorHandler.class)
interface UnframedGrpcErrorHandlerSubstitution {

    @Substitute
    static UnframedGrpcErrorHandler ofJson() {
        return UnframedGrpcErrorHandler.ofPlainText();
    }
}
