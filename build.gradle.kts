plugins {
    java
    application
}

group = "keylens"
version = "0.1.0"

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.hdrhistogram:HdrHistogram:2.2.2")
    testImplementation(platform("org.junit:junit-bom:5.11.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.compilerArgs.add("-Xlint:all")
}

application {
    mainClass = "keylens.Main"
}

tasks.jar {
    archiveFileName = "keylens.jar"
    manifest {
        attributes["Main-Class"] = "keylens.Main"
    }
    // Bundle the dependencies (just HdrHistogram) so `java -jar` needs nothing else.
    from(configurations.runtimeClasspath.map { classpath -> classpath.map { zipTree(it) } })
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "module-info.class", "META-INF/versions/*/module-info.class")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
