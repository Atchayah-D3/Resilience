# syntax=docker/dockerfile:1
# rrb-api image. Build from the kit root:   docker build -t rrb-api:1.0.0 app
# Configuration is the same environment variables as app/src/main/resources/application.yml
# (DB_PRIMARY_HOST, DB_REPLICA_*, DB_NAME, DB_USER, DB_PASSWORD, RRB_TOKEN_SECRET, ...).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q dependency:go-offline
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -DskipTests package && cp target/rrb-api.jar /rrb-api.jar

FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 rrb
COPY --from=build /rrb-api.jar /opt/rrb/rrb-api.jar
USER rrb
# Heap follows the container memory limit (--memory). ZGC as in README section 2.
ENV APP_PORT=8080 MGMT_PORT=8081 \
    JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+UseZGC -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080 8081
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /opt/rrb/rrb-api.jar"]
