plugins {
    `java-library`
    `maven-publish`
}

group = "io.cornucopia"
version = "0.2.0"
repositories { mavenCentral() }

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
    withSourcesJar()
}
dependencies {
    implementation("com.github.luben:zstd-jni:1.5.7-3")
    testImplementation("org.junit.jupiter:junit-jupiter:6.0.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:6.0.3")
}
tasks.test { useJUnitPlatform() }
tasks.register<Sync>("runtimeBundle") {
    dependsOn(tasks.jar)
    into(layout.buildDirectory.dir("runtime"))
    from(tasks.jar, configurations.runtimeClasspath)
}
publishing {
    publications { create<MavenPublication>("library") { from(components["java"]) } }
}
