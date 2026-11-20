# syntax=docker/dockerfile:1.7
# One Dockerfile for all services: `docker build --build-arg SERVICE=order-service .`
# Maven runs inside the build stage, so the host needs nothing but Docker.

FROM maven:3.9.9-eclipse-temurin-21 AS build
ARG SERVICE
WORKDIR /workspace
# Bound Maven's heap so parallel image builds can't exhaust the Docker VM's memory.
ENV MAVEN_OPTS="-Xmx768m"

# Copy POMs first so dependency resolution is cached independently of source changes.
COPY pom.xml .
COPY commerce-common/pom.xml commerce-common/
COPY order-service/pom.xml order-service/
COPY inventory-service/pom.xml inventory-service/
COPY payment-service/pom.xml payment-service/
COPY notification-service/pom.xml notification-service/
COPY integration-tests/pom.xml integration-tests/

COPY commerce-common/src commerce-common/src
COPY ${SERVICE}/src ${SERVICE}/src

RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -q -pl ${SERVICE} -am package -DskipTests \
 && cp ${SERVICE}/target/${SERVICE}-exec.jar /app.jar

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S app -G app
USER app
WORKDIR /app
COPY --from=build /app.jar app.jar
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
