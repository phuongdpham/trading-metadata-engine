plugins {
    java
    application
}

group = "com.tme"
version = "0.1.0"

repositories {
    mavenCentral()
}

val aeronVersion = "1.54.3"
val sbeVersion = "1.42.1"
val hdrHistogramVersion = "2.2.2"
val kafkaVersion = "4.4.0"
val junitVersion = "5.12.2"

val sbeTool = configurations.create("sbeTool")

dependencies {
    implementation("io.aeron:aeron-all:$aeronVersion")
    implementation("org.hdrhistogram:HdrHistogram:$hdrHistogramVersion")
    implementation("org.apache.kafka:kafka-clients:$kafkaVersion")
    implementation("org.slf4j:slf4j-simple:2.0.17")

    sbeTool("uk.co.real-logic:sbe-tool:$sbeVersion")

    testImplementation(platform("org.junit:junit-bom:$junitVersion"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val requiredJvmArgs = listOf(
    "-XX:+UseCompactObjectHeaders",
    "--sun-misc-unsafe-memory-access=allow",
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED"
)

java {
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(25)
    options.encoding = "UTF-8"
}

application {
    mainClass.set("com.tme.driver.HotPlaneLauncher")
    applicationDefaultJvmArgs = requiredJvmArgs
}

val sbeSchemaFile = rootProject.file("../schemas/sbe/marketdata.xml")
val generatedJavaSbeDir = layout.buildDirectory.dir("generated/sources/sbe/java/main")
val generatedGoSbeRootDir = rootProject.file("../warm-plane/pkg")
val generatedGoSbeDir = rootProject.file("../warm-plane/pkg/sbe")

sourceSets {
    main {
        java.srcDir(generatedJavaSbeDir)
    }
}

val generateJavaSbe = tasks.register<JavaExec>("generateJavaSbe") {
    group = "code generation"
    description = "Generate Java SBE flyweights from schemas/sbe/marketdata.xml"
    classpath = sbeTool
    mainClass.set("uk.co.real_logic.sbe.SbeTool")
    inputs.file(sbeSchemaFile)
    outputs.dir(generatedJavaSbeDir)
    jvmArgs = requiredJvmArgs
    systemProperties(
        "sbe.target.language" to "Java",
        "sbe.output.dir" to generatedJavaSbeDir.get().asFile.absolutePath,
        "sbe.java.generate.interfaces" to "false",
        "sbe.xinclude.aware" to "true"
    )
    args = listOf(sbeSchemaFile.absolutePath)
}

val generateGoSbe = tasks.register<JavaExec>("generateGoSbe") {
    group = "code generation"
    description = "Generate Go SBE codecs from schemas/sbe/marketdata.xml"
    classpath = sbeTool
    mainClass.set("uk.co.real_logic.sbe.SbeTool")
    inputs.file(sbeSchemaFile)
    outputs.dir(generatedGoSbeDir)
    jvmArgs = requiredJvmArgs
    systemProperties(
        "sbe.target.language" to "Golang",
        "sbe.output.dir" to generatedGoSbeRootDir.absolutePath,
        "sbe.target.namespace" to "sbe",
        "sbe.go.generate.generate.flyweights" to "true"
    )
    args = listOf(sbeSchemaFile.absolutePath)
}

val generateSbe = tasks.register("generateSbe") {
    group = "code generation"
    description = "Generate Java and Go SBE codecs"
    dependsOn(generateJavaSbe, generateGoSbe)
}

tasks.named("compileJava") {
    dependsOn(generateJavaSbe)
}

tasks.withType<JavaExec>().configureEach {
    if (name != "generateJavaSbe" && name != "generateGoSbe") {
        jvmArgs(requiredJvmArgs)
    }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    jvmArgs(requiredJvmArgs)
    testLogging {
        events("passed", "skipped", "failed")
        showStandardStreams = true
    }
}

val ipcLatencyBench = tasks.register<Test>("ipcLatencyBench") {
    group = "verification"
    description = "Run 1M-event Aeron IPC latency + zero-GC verification with -Xlog:gc*:stdout"
    useJUnitPlatform {
        includeTags("ipc-bench")
    }
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    jvmArgs(
        requiredJvmArgs + listOf(
            "-Xms1g",
            "-Xmx1g",
            "-XX:+AlwaysPreTouch",
            "-Xlog:gc*:stdout:time,level,tags"
        )
    )
    testLogging {
        events("passed", "failed")
        showStandardStreams = true
    }
    outputs.upToDateWhen { false }
}

val kafkaOutageTest = tasks.register<Test>("kafkaOutageTest") {
    group = "verification"
    description = "Run 15s Redpanda outage isolation test against Docker Redpanda"
    useJUnitPlatform {
        includeTags("kafka-outage")
    }
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    jvmArgs(requiredJvmArgs + listOf("-Xms512m", "-Xmx512m"))
    testLogging {
        events("passed", "failed")
        showStandardStreams = true
    }
    outputs.upToDateWhen { false }
}

tasks.named<Test>("test") {
    useJUnitPlatform {
        excludeTags("ipc-bench", "kafka-outage")
    }
}
