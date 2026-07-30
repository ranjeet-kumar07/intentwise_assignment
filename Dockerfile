# Multi-stage build: the runtime image carries a JRE and one jar, not Maven and a source tree.

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build

# Dependencies resolve in their own layer so a source-only change does not re-download the world.
COPY pom.xml .
RUN mvn -q -B dependency:go-offline

COPY src ./src
# Tests run in CI, not in the image build: a reviewer running `docker compose up` should not have
# their container build fail on a flaky timing assertion.
RUN mvn -q -B clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app

# Non-root. This process makes outbound HTTP calls to arbitrary configured hosts, which is exactly
# the kind of thing you do not want running as uid 0.
RUN addgroup -S ingestion && adduser -S ingestion -G ingestion \
    && mkdir -p /app/data && chown -R ingestion:ingestion /app

COPY --from=build --chown=ingestion:ingestion /build/target/*.jar /app/app.jar

USER ingestion
EXPOSE 8080

# Container-aware heap sizing, and /dev/urandom so SecureRandom seeding cannot block on a
# container with a shallow entropy pool.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+UseContainerSupport -Djava.security.egd=file:/dev/./urandom"

HEALTHCHECK --interval=15s --timeout=5s --start-period=45s --retries=5 \
    CMD wget -qO- http://localhost:8080/actuator/health | grep -q '"status":"UP"' || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
