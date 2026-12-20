plugins {
    id("java-conventions")
    id("org.springframework.boot")
}

tasks.named<org.springframework.boot.gradle.tasks.bundling.BootJar>("bootJar") {
    archiveFileName = "${project.name}.jar"
}

// Only the executable jar is shipped; the plain jar would just be noise in build/libs.
tasks.named<Jar>("jar") {
    enabled = false
}
