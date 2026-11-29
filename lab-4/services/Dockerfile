# syntax=docker/dockerfile:1.7
# Builds any service: docker build -f services/Dockerfile --build-arg SERVICE=<dir> .

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY evlib/pom.xml evlib/
COPY services/catalog/pom.xml services/catalog/
COPY services/booking/pom.xml services/booking/
COPY services/billing/pom.xml services/billing/
COPY services/notification/pom.xml services/notification/
COPY agents/pom.xml agents/
COPY agents/agentkit/pom.xml agents/agentkit/
COPY agents/fc-client/pom.xml agents/fc-client/
COPY agents/mcp-server/pom.xml agents/mcp-server/
COPY agents/booking-agent/pom.xml agents/booking-agent/
COPY agents/billing-agent/pom.xml agents/billing-agent/
COPY evlib/src evlib/src
ARG SERVICE
COPY services/${SERVICE}/src services/${SERVICE}/src
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -q -pl services/${SERVICE} -am package -DskipTests
RUN java -Djarmode=tools -jar services/${SERVICE}/target/app.jar extract --layers --launcher --destination /app

FROM eclipse-temurin:17-jre
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY --from=build /app/dependencies/ ./
COPY --from=build /app/spring-boot-loader/ ./
COPY --from=build /app/snapshot-dependencies/ ./
COPY --from=build /app/application/ ./
USER app

EXPOSE 8000
HEALTHCHECK --interval=5s --timeout=2s --retries=5 --start-period=60s \
    CMD wget -q -O /dev/null http://localhost:8000/health || exit 1

# Exec form keeps java as PID 1, so SIGTERM reaches Spring and the replica deregisters from Consul.
ENTRYPOINT ["java", "-XX:+UseSerialGC", "-XX:MaxRAMPercentage=75", "-XX:TieredStopAtLevel=1", \
            "org.springframework.boot.loader.launch.JarLauncher"]
