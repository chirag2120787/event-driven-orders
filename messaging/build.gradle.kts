plugins {
    id("java-conventions")
    `java-test-fixtures`
}

dependencies {
    api(project(":event-contracts"))
    api("org.springframework.boot:spring-boot-starter-data-jpa")
    api("org.springframework.kafka:spring-kafka")
    implementation("org.springframework.boot:spring-boot-autoconfigure")
    implementation("org.springframework.boot:spring-boot-starter-json")
    implementation("io.micrometer:micrometer-core")
    implementation("io.micrometer:micrometer-tracing")

    annotationProcessor("org.springframework.boot:spring-boot-configuration-processor")

    // Shared integration-test setup for the services: Testcontainers and a small Kafka client.
    testFixturesImplementation(platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES))
    testFixturesApi("org.springframework.boot:spring-boot-testcontainers")
    testFixturesApi("org.testcontainers:junit-jupiter")
    testFixturesApi("org.testcontainers:postgresql")
    testFixturesApi("org.testcontainers:kafka")
    testFixturesApi("org.awaitility:awaitility")
    testFixturesImplementation("org.springframework.boot:spring-boot-test")
    testFixturesImplementation("org.junit.jupiter:junit-jupiter-api")
}
