plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.spring)
    alias(libs.plugins.spring.boot)
    alias(libs.plugins.spring.dependency.management)
    alias(libs.plugins.avro)
}

group = "com.stitch80"
version = "1.0.0-SNAPSHOT"

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

dependencies {
    // Spring Boot
    implementation("org.springframework.boot:spring-boot-starter-webflux")
    implementation("org.springframework.boot:spring-boot-starter-actuator")

    // Kotlin
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation(libs.coroutines.core)
    implementation(libs.coroutines.reactor)
    implementation(libs.jackson.kotlin)

    // Kafka
    implementation(libs.kafka.clients)
    implementation(libs.avro)
    implementation(libs.confluent.avro.serializer)

    // Netty native DNS resolver for macOS (avoids fallback warning on Apple Silicon)
    // Only relevant for local development — harmless no-op on Linux
    if (org.gradle.internal.os.OperatingSystem.current().isMacOsX) {
        runtimeOnly("io.netty:netty-resolver-dns-native-macos::osx-aarch_64")
    }

    // Logging
    implementation(libs.kotlin.logging)

    // Metrics
    implementation("io.micrometer:micrometer-registry-prometheus")

    // Testing
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("io.projectreactor:reactor-test")
    testImplementation(libs.coroutines.core)
    testImplementation(libs.coroutines.test)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

avro {
    setCreateSetters(false)
    setFieldVisibility("PRIVATE")
}

tasks.withType<Test> {
    useJUnitPlatform()
}
