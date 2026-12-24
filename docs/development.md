# Development

Run commands in this guide from the repository root. Use JDK 25 and the Maven wrapper. The wrapper selects Maven 3.10.3; the build accepts Maven 3.9.9 or newer. `just` is optional and wraps the Maven commands in [justfile](../justfile).

## Build and check

| Task                                           | Command             |
| ---------------------------------------------- | ------------------- |
| Check the Java and Maven toolchain             | `./mvnw --version`  |
| Compile the default reactor                    | `./mvnw -B compile` |
| Run its tests                                  | `./mvnw -B test`    |
| Run tests, coverage reports, and Javadoc lint  | `./mvnw -B verify`  |
| Install artifacts locally                      | `./mvnw -B install` |
| Check justfile formatting and run verification | `just ci`           |

For one test class and its module dependencies:

```sh
./mvnw -B -pl otlp4j-samples -am test \
  -Dtest=OtlpE2eDemoTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

Replace the module and test name as needed. See [Sample scenarios](../otlp4j-samples/README.md) for what this test demonstrates.

## Test the boundary affected by a change

Read related tests before adding cases. Reuse setup and focus assertions on failures that would expose an implementation defect, rather than repeating validations already covered elsewhere.

| Change | Relevant checks |
| --- | --- |
| Domain values or codec mappings | Malformed inputs, round trips, property tests, item-count and routing parity |
| Graph assembly | Diagnostics, signal support, sharing, connector pairs, and cycle rejection |
| Buffering or concurrency | Admission, overflow, loss reports, flush barriers, late outcomes, and worker failure |
| Wire transport | HTTP/gRPC conformance, compression, size limits, TLS, retries, and server hints |
| Lifecycle | Startup rollback, shutdown ordering, deadlines, and resource cleanup |
| SDK adapters | Snapshot isolation, field mappings, result translation, and borrowed-input lifecycle |
| Application workflows | Sample scenarios with observable transformations and delivery |

The `otlp4j-conformance` tests share no protocol code with otlp4j: their senders are the JDK HTTP client and grpc-java, and `FakeBackend` is a destination that answers as each test says. The `otlp4j-testing` module supplies the fixtures that several modules use, and the [TLS certificates](../otlp4j-testing/src/main/resources/dev/nthings/otlp4j/testing/tls/README.md).

A gRPC receiver's graceful stop takes up to a second, to drain an open HTTP/2 connection. Wire tests therefore stop the receivers they start together when the test class finishes, through `WireCleanup` in the transport tests and `Gateways` in the conformance tests. Stop a receiver inside a test only when the test asserts on that shutdown.

Coverage reports support inspection without imposing a percentage gate. The aggregate report is written to `otlp4j-coverage/target/site/jacoco-aggregate/index.html`.

Choose tests that can expose a real defect: lost or duplicated telemetry, incorrect filtering, backpressure, retry decisions, cancellation, and incomplete draining. Use distinguishable inputs and independent expected outcomes. Keep malformed inputs in focused failure cases, and make ordinary fixtures coherent.

Do not write or keep tests of these kinds:

- **Build or architecture invariants:** API shape, enum inventories, defaults, dependency layout, or build internals.
- **Unrealistic scenarios:** states that no real caller or component can produce, such as a payload that contradicts its own metadata.
- **Trivial behavior:** null checks, range checks on a single value, accessors, and factories that only copy fields.

## Generate protocol sources

The proto module's `src/main/proto/opentelemetry/` subtree mirrors the checked-out upstream schema source. Do not hand-edit the mirror. Refresh it through:

```sh
just update-protos
just proto
```

The first recipe initializes the schema submodule and copies its `opentelemetry/` directory. It copies the revision the superproject records for the submodule; it does not choose a newer upstream revision. To adopt one, check out the release tag inside `opentelemetry-proto` and stage it with `git add opentelemetry-proto` before running the recipe, because the recipe resets an unstaged submodule checkout to the recorded revision. The second recipe generates protobuf and gRPC sources.

Without `just`, source generation is:

```sh
./mvnw -B -pl otlp4j-proto -am generate-sources
```

Retain upstream license headers and keep project-specific notes [outside the mirror](../otlp4j-proto/src/main/proto/README.md). After a schema change, verify codec mappings and wire behavior for every affected signal.

## Optional builds

The default reactor excludes JMH benchmarks. Build and run them through `just bench`, or use the commands and measurement guidance in [Performance measurements](../otlp4j-benchmarks/baselines/README.md). Performance claims need measurements for the relevant workload and environment.

### Native images

Both commands below need the JDK of the [GraalVM release that otlp4j supports](transport.md#native-images) on `JAVA_HOME`. They are separate from JPMS runtime-image packaging.

| Task                                                                 | Command                                             |
| -------------------------------------------------------------------- | --------------------------------------------------- |
| Run the conformance tests as a native image                          | `just native-test`                                  |
| Package the end-to-end sample, with `OtlpE2eDemo` as the entry point | `./mvnw -B -pl otlp4j-samples -am package -Pnative` |

Without `just`, the native conformance run is:

```sh
./mvnw -B -pl otlp4j-conformance -am test -Pnative \
  -Dtest='dev.nthings.otlp4j.conformance.*Test' \
  -Dsurefire.failIfNoSpecifiedTests=false
```

A native image can build and still fail when it runs, because it has no reflection, resources, or generated classes beyond what the build could see. Run the conformance tests natively after upgrading gRPC, Netty, protobuf, Jackson, or the OpenTelemetry SDK, and after changing how the codec, the transport, or the OpenTelemetry adapters use them. The `Native image` workflow does so for pull requests that touch those parts, on the supported GraalVM release.

When a native test fails and its JVM counterpart passes, prefer a direct call over reflection. Where a dependency leaves no such choice, add reachability metadata under the module's `META-INF/native-image/`.

The metadata of the transport also covers types that Netty lists in its own JARs. The Maven and Gradle plugins for native images take metadata from [GraalVM's repository](https://github.com/oracle/graalvm-reachability-metadata) by default, and for several Netty and gRPC JARs the repository replaces what the JAR lists with less.

The conformance image is strict (`--exact-reachability-metadata`) for the transport and these libraries, so a missing type ends the run. Channel handlers are the exception: when the metadata lacks a handler, Netty skips its events without an error, the traffic stops, and the tests fail or hang. After you add a handler that overrides an event method, or upgrade Netty or gRPC, make sure that the metadata lists the handler's class.

To see every other missing type in one run, start the image that the native run built again, in the mode that only warns:

```sh
cd otlp4j-conformance
target/native-tests -XX:MissingRegistrationReportingMode=Warn \
  -Djunit.platform.listeners.uid.tracking.output.dir=target/maven-surefire-plugin-test-ids \
  --xml-output-dir target/native-test-reports
```

## Maintain the guides

Organize documentation around readers' decisions and tasks, following the reader focus of [ISO 24495-1's plain-language principles](https://www.iplfederation.org/iso-standard/). Keep current behavior and practical limits easy to locate and apply.

- Put each rule or default in one guide and link to it from other pages.
- Use focused paragraphs for explanations, tables for exact mappings, and lists for actions or choices.
- Use diagrams for relationships and event order; choose the Mermaid type that fits the information.
- Describe supported behavior and requirements without change journals or em dashes.
- Check example signatures against source and validate links after reorganizing sections.
- Run Prettier on edited Markdown files only, using the installed configuration.

For example, after editing one guide:

```sh
prettier --write docs/pipelines.md
prettier --check docs/pipelines.md
```
