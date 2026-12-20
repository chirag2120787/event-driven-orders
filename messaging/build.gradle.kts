plugins {
    id("java-conventions")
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
}
