
# Stage 1: Build the custom interceptor
FROM maven:3.9-eclipse-temurin-8 AS builder

WORKDIR /build

COPY interceptor/pom.xml .
COPY src/EventClassifierInterceptor.java src/main/java/com/skypulse/flume/EventClassifierInterceptor.java

RUN mvn clean package -DskipTests

# Stage 2: Prepare Flume runtime
FROM eclipse-temurin:8-jre

ARG FLUME_VERSION=1.11.0
ARG HADOOP_VERSION=3.2.1

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://archive.apache.org/dist/flume/${FLUME_VERSION}/apache-flume-${FLUME_VERSION}-bin.tar.gz \
    | tar -xz -C /opt && mv /opt/apache-flume-${FLUME_VERSION}-bin /opt/flume

RUN curl -fsSL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
    | tar -xz -C /opt && mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop

RUN rm -f /opt/flume/lib/guava-*.jar \
    && cp /opt/hadoop/share/hadoop/common/lib/guava-*.jar /opt/flume/lib/

COPY --from=builder /build/target/event-classifier-1.0.jar /opt/flume/lib/

ENV FLUME_HOME=/opt/flume
ENV HADOOP_HOME=/opt/hadoop
ENV JAVA_OPTS="-Xms256m -Xmx512m"

