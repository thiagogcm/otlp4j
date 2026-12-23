FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 \
    ./mvnw -B -ntp -pl otlp4j-samples -am -DskipTests package \
        dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/modules \
    && cp otlp4j-samples/target/otlp4j-samples-*.jar otlp4j-samples/target/modules/

FROM eclipse-temurin:25-jre
COPY --from=build /src/otlp4j-samples/target/modules /app/modules
USER 10001
EXPOSE 4317
ENTRYPOINT ["java", "--module-path", "/app/modules", \
    "--module", "dev.nthings.otlp4j.samples/dev.nthings.otlp4j.samples.CollectorDemo"]
