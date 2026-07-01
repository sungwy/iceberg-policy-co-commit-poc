// Atomic Policy Updates POC — single-module build, SKIP-TO-PHASE-2.
// This build compiles against a LOCAL PATCHED ICEBERG SOURCE TREE via a Gradle
// composite build, because Phase 2 (PolicyUpdate through real CatalogHandlers)
// requires editing Iceberg core in place. The fork is a SIBLING directory, NOT
// committed into this repo. See context/decisions.md.
//
// settings.gradle.kts must contain:  includeBuild("../iceberg")
//
// NOTE: versions are a pinned STARTING POINT, not resolved in the environment
// that generated this file. The composite build (building Iceberg from source)
// is the slowest, most environment-sensitive step and is now the FIRST thing
// that must work — confirm your environment can build apache/iceberg from source
// before relying on this. Run `./gradlew build` and settle it up front.

plugins {
    java
    // Scala is used ONLY for the vendor side-loaded Spark grammar add-on (test scope): the
    // injectParser-based MASK parser, its logical node, and the SparkSessionExtensions entry point.
    scala
    application
}

group = "dev.poc.atomicpolicy"
version = "0.1.0"

java {
    // Java 17 (brew-installed; path in gradle.properties). Matches the brief and is required for
    // the Step-3 Spark tests — Spark 3.5 is not supported on Java 21.
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17))
    }
}

repositories {
    mavenCentral()
}

// ---- pinned versions ----
// When using includeBuild, the iceberg-* coordinates below are SUBSTITUTED by
// the sibling source build (Gradle matches group:name and uses ../iceberg).
// Keep the version aligned with the fork's checked-out tag so non-substituted
// transitive deps resolve consistently.
val icebergVersion = "1.7.1"      // match the tag your ../iceberg fork is based on
val sparkVersion = "3.5.3"        // Spark 3.5 + Scala 2.12 is the safest combo
val scalaBinary = "2.12"
val jacksonVersion = "2.17.2"
val junitVersion = "5.10.2"
val assertjVersion = "3.25.3"
val h2Version = "2.2.224"

dependencies {
    // --- Iceberg (SUBSTITUTED by the sibling fork via includeBuild) ---
    // InMemoryCatalog lives in iceberg-core main, so no test-jar is needed for
    // Steps 0–2. RESTCatalogAdapter (core test sources) is only required for the
    // later Spark-interop path; re-add `iceberg-core:$icebergVersion:tests` then.
    implementation("org.apache.iceberg:iceberg-api:$icebergVersion")
    implementation("org.apache.iceberg:iceberg-core:$icebergVersion")
    // Step 5: RESTCatalogAdapter + Route live in core's TEST sources. Iceberg exposes them only as a
    // legacy `tests`-classifier jar (via deploy.gradle's `archives`/`testArtifacts`), which Gradle
    // composite substitution can't resolve as a variant. So consume the built test-jar as a lazy
    // flat file (newest match); the cross-build task dep below forces the fork to build it.
    testImplementation(
        files(provider {
            fileTree("../iceberg/core/build/libs") { include("iceberg-core-*-tests.jar") }
                .files
                .maxByOrNull { it.lastModified() }
        }))

    // --- JSON ---
    implementation("com.fasterxml.jackson.core:jackson-databind:$jacksonVersion")

    // --- storage backing for the JDBC single-transaction atomicity proof ---
    implementation("com.h2database:h2:$h2Version")

    // --- HTTP: JDK built-in com.sun.net.httpserver (no extra dependency) ---

    // --- Spark (Step 3: fused ALTER TABLE … GRANT …) ---
    // The patched grammar + AddColumnWithGrants plan live in the spark-extensions module,
    // substituted from the fork via includeBuild. spark-sql provides the SparkSession parser.
    testImplementation("org.apache.iceberg:iceberg-spark-extensions-3.5_$scalaBinary:$icebergVersion")
    // ExtendedParser (referenced by the extensions parser) lives in the base spark module.
    testImplementation("org.apache.iceberg:iceberg-spark-3.5_$scalaBinary:$icebergVersion")
    testImplementation("org.apache.spark:spark-sql_$scalaBinary:$sparkVersion")

    // --- Scala for the vendor grammar add-on (test scope; matches Spark 3.5's Scala 2.12.18) ---
    testImplementation("org.scala-lang:scala-library:2.12.18")

    // --- tests ---
    testImplementation("org.junit.jupiter:junit-jupiter:$junitVersion")
    testImplementation("org.assertj:assertj-core:$assertjVersion")

    // Make the "bound field-id" log lines from the commit path visible in output.
    testRuntimeOnly("org.slf4j:slf4j-simple:2.0.13")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.13")
}

application {
    mainClass.set("dev.poc.atomicpolicy.server.PocCatalogServer")
}

// Force the sibling fork to build its core test-jar (RESTCatalogAdapter) before we compile/run
// tests that consume it as a flat file.
tasks.named("compileTestJava") {
    dependsOn(gradle.includedBuild("iceberg").task(":iceberg-core:testJar"))
}

// Scala 2.12 cannot emit JVM-17 bytecode (it targets Java 8 and runs fine on a JDK-17 runtime).
// Gradle infers -target:jvm-1.17 from the Java-17 toolchain, which scalac 2.12 rejects, so pin the
// Scala target to 8 explicitly.
tasks.withType<ScalaCompile>().configureEach {
    targetCompatibility = "8"
    scalaCompileOptions.additionalParameters = listOf("-target:jvm-1.8")
}

tasks.test {
    dependsOn(gradle.includedBuild("iceberg").task(":iceberg-core:testJar"))
    useJUnitPlatform()
    testLogging {
        events("passed", "skipped", "failed")
        showStandardStreams = true
    }
    // Spark 3.5 on JDK 17 needs these module opens (Catalyst/Janino reflection, Tungsten unsafe).
    jvmArgs(
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/java.io=ALL-UNNAMED",
        "--add-opens=java.base/java.net=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
        "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
        "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED")
}

// Build ordering reminder (see CLAUDE.md):
// 1) composite build green against ../iceberg
// 2) add PolicyUpdate to forked parser + CatalogHandlers; hit the contract checkpoint
// 3) API-direct atomic-rollback proof (JDBC txn) — the headline, build this BEFORE SQL
// 4) fused ALTER TABLE … GRANT … grammar + binding-at-commit tests
