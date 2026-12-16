# Build stage: compile and package the app with its dependencies.
FROM sbtscala/scala-sbt:eclipse-temurin-21.0.13.1_2_1.13.2_2.13.18 AS build
WORKDIR /build
# Keep sbt small enough for a default Docker Desktop or Podman VM.
ENV SBT_OPTS="-Xmx1g -XX:MaxMetaspaceSize=512m"
COPY project/build.properties project/plugins.sbt project/
COPY build.sbt .
# Dependencies first, so code changes do not download Spark again.
RUN sbt -batch update
COPY src src
RUN sbt -batch stage

# Runtime stage: a JRE and the packaged app, nothing else.
FROM eclipse-temurin:21.0.13.1_2-jre-noble
COPY --from=build /build/target/universal/stage /app
# data/ and results/ are created relative to this directory.
WORKDIR /work
ENTRYPOINT ["/app/bin/delta-deletion"]
CMD ["scale=small"]
