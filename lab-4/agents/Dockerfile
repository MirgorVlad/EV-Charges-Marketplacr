# syntax=docker/dockerfile:1.7
# Builds an agent (ЛР4): docker build -f agents/Dockerfile --build-arg AGENT=<dir> .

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
COPY agents/agentkit/src agents/agentkit/src
ARG AGENT
COPY agents/${AGENT}/src agents/${AGENT}/src
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -q -pl agents/${AGENT} -am package -DskipTests
RUN java -Djarmode=tools -jar agents/${AGENT}/target/app.jar extract --layers --launcher --destination /app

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

ENTRYPOINT ["java", "-XX:+UseSerialGC", "-XX:MaxRAMPercentage=75", "-XX:TieredStopAtLevel=1", \
            "org.springframework.boot.loader.launch.JarLauncher"]
