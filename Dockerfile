# syntax=docker/dockerfile:1
# Builds either service: docker build --build-arg SERVICE=order-service .

FROM eclipse-temurin:21-jdk-noble AS build
WORKDIR /workspace
ARG SERVICE

# Build scripts first so dependency resolution is cached independently of source changes.
COPY gradlew settings.gradle.kts gradle.properties ./
COPY gradle gradle
COPY buildSrc buildSrc
COPY event-contracts/build.gradle.kts event-contracts/
COPY messaging/build.gradle.kts messaging/
COPY order-service/build.gradle.kts order-service/
COPY payment-service/build.gradle.kts payment-service/
RUN --mount=type=cache,target=/root/.gradle,sharing=locked ./gradlew --no-daemon :${SERVICE}:dependencies > /dev/null

COPY event-contracts event-contracts
COPY messaging messaging
COPY ${SERVICE} ${SERVICE}
RUN --mount=type=cache,target=/root/.gradle,sharing=locked ./gradlew --no-daemon :${SERVICE}:bootJar \
    && java -Djarmode=tools -jar ${SERVICE}/build/libs/${SERVICE}.jar extract --layers --launcher --destination /extracted

FROM eclipse-temurin:21-jre-noble
WORKDIR /app
RUN groupadd --system app && useradd --system --gid app app
USER app

# One layer per Spring Boot jar layer: dependency layers rarely change and stay cached.
COPY --from=build /extracted/dependencies/ ./
COPY --from=build /extracted/spring-boot-loader/ ./
COPY --from=build /extracted/snapshot-dependencies/ ./
COPY --from=build /extracted/application/ ./

ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
