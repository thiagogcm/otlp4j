# Getting started

This guide installs otlp4j and runs a trace pipeline that prints how many spans it got. It ends in a function of your own, so you do not need a collector, network port, or credentials.

## Install the snapshot

Use JDK 25. From the repository root, install the modules into your local Maven repository:

```sh
./mvnw -B install
```

In your application, set the compiler release to `25` and add these dependencies:

```xml
<properties>
  <maven.compiler.release>25</maven.compiler.release>
</properties>

<dependencies>
  <dependency>
    <groupId>dev.nthings.otlp4j</groupId>
    <artifactId>otlp4j-model</artifactId>
    <version>0.1.0-SNAPSHOT</version>
  </dependency>
  <dependency>
    <groupId>dev.nthings.otlp4j</groupId>
    <artifactId>otlp4j-service</artifactId>
    <version>0.1.0-SNAPSHOT</version>
  </dependency>
</dependencies>
```

The service dependency brings the core contracts. Add modules only for the capabilities you use:

| Capability                          | Additional artifact    |
| ----------------------------------- | ---------------------- |
| OTLP network receivers or exporters | `otlp4j-transport`     |
| Built-in processors and connectors  | `otlp4j-components`    |
| OpenTelemetry Java adapters         | `otlp4j-opentelemetry` |

All artifacts use the group and version shown above. A JPMS application also declares the modules it reads in `module-info.java`; see [module boundaries](architecture.md#modules).

## Run a first pipeline

Save this class as `FirstPipeline.java` in your application's sources and run its `main` method:

```java
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Pipeline;
import java.time.Instant;

public class FirstPipeline {

    public static void main(String[] args) throws InterruptedException {
        var start = Instant.now();
        var span = Span.builder()
                .traceId("0102030405060708090a0b0c0d0e0f10")
                .spanId("0102030405060708")
                .name("GET /checkout")
                .kind(Span.Kind.SERVER)
                .startTime(start)
                .endTime(start.plusMillis(20))
                .build();
        var batch = TracesData.of(
                Resource.ofService("checkout"), InstrumentationScope.of("first-pipeline", "1.0"), span);

        try (var traces = Pipeline.traces()
                .to("print", data -> System.out.println("Received " + data.itemCount() + " span(s)"))
                .start()) {
            System.out.println(traces.submit(batch));
        }
    }
}
```

The program prints:

```text
Received 1 span(s)
Accepted[]
```

The pipeline has no buffer, so `submit` returns once the print function has returned. A function that throws makes the result a rejection, which you may submit again. The `try` block stops the pipeline.

## Continue with your use case

- [Typed pipelines](pipelines.md) shows OTLP export, transformations, and buffered delivery.
- [Gateway graphs](gateways.md) shows network input and multiple signal paths.
- [SDK integration](sdk-integration.md) connects existing instrumentation.
- [Sample scenarios](../otlp4j-samples/README.md) exercises two real OTLP hops without an external collector.

Before adding buffering or retries, read [Delivery and lifecycle](delivery.md) so your application handles both submission results and later delivery losses.
