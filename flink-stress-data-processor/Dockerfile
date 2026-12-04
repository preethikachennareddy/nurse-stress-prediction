# Build context: repository root (the job jar bundles schemas/sensor_event.avsc).
#
# Stage 1 builds the shaded job jar. Stage 2 is the Flink runtime with the jar
# in usrlib/, so the JobManager starts the job itself (application mode):
# `docker compose up` needs no manual jar upload.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY schemas ./schemas
COPY flink-stress-data-processor/pom.xml ./flink-stress-data-processor/pom.xml
RUN cd flink-stress-data-processor && mvn -q -B dependency:go-offline || true
COPY flink-stress-data-processor/src ./flink-stress-data-processor/src
RUN cd flink-stress-data-processor && mvn -q -B package -DskipTests

FROM flink:1.19.3-java17
# Prometheus metrics reporter (ships in opt/ or plugins/ depending on the image build).
RUN if [ ! -d /opt/flink/plugins/metrics-prometheus ]; then \
      mkdir -p /opt/flink/plugins/metrics-prometheus && \
      cp /opt/flink/opt/flink-metrics-prometheus-*.jar /opt/flink/plugins/metrics-prometheus/; \
    fi \
 && mkdir -p /opt/flink/checkpoints /opt/flink/usrlib \
 && chown -R flink:flink /opt/flink/checkpoints /opt/flink/usrlib
COPY --from=build --chown=flink:flink \
     /build/flink-stress-data-processor/target/flink-stress-data-processor-1.0-SNAPSHOT.jar \
     /opt/flink/usrlib/stress-job.jar
