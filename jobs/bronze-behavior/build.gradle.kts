import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar

plugins {
    id("tidelake.java-conventions")
    id("com.gradleup.shadow")
}

// 고정한 contracts 커밋의 스키마를 빌드 때 받아 리소스로 싣는다. 형식을 손으로 다시 정의하지 않는다.
val contractsDir = providers.environmentVariable("CONTRACTS_DIR")
    .orElse(rootProject.layout.projectDirectory.dir("../contracts").asFile.absolutePath)
val contractsCommit = providers.fileContents(rootProject.layout.projectDirectory.file("contracts.lock"))
    .asText
    .map { text -> Regex("""commit\s*=\s*"([0-9a-f]{40})"""").find(text)!!.groupValues[1] }
val contractResources = layout.buildDirectory.dir("generated/contract-resources")

val fetchContractSchema = tasks.register<Exec>("fetchContractSchema") {
    val target = contractResources.map { it.file("contracts/UserBehaviorEvent.avsc") }
    inputs.property("commit", contractsCommit)
    outputs.file(target)
    commandLine(
        "git", "-C", contractsDir.get(), "show",
        "${contractsCommit.get()}:schemas/avro/commerce/behavior/UserBehaviorEvent.avsc",
    )
    doFirst {
        target.get().asFile.parentFile.mkdirs()
        standardOutput = target.get().asFile.outputStream()
    }
}

// 계약의 유효한 예시 메시지를 테스트 입력으로 쓴다.
val contractTestResources = layout.buildDirectory.dir("generated/contract-test-resources")

val fetchContractExamples = tasks.register<Exec>("fetchContractExamples") {
    val target = contractTestResources.map { it.dir("contracts") }
    inputs.property("commit", contractsCommit)
    outputs.dir(target)
    commandLine(
        "sh", "-c",
        "mkdir -p \"\$1\" && git -C \"\$2\" archive \"\$3\" examples | tar -x -C \"\$1\"",
        "fetch", target.get().asFile.absolutePath, contractsDir.get(), contractsCommit.get(),
    )
}

sourceSets.test {
    resources.srcDir(files(contractTestResources).builtBy(fetchContractExamples))
}

sourceSets.main {
    resources.srcDir(files(contractResources).builtBy(fetchContractSchema))
}

dependencies {
    // Flink 배포판에 이미 들어 있어 잡 jar에는 싣지 않는다.
    compileOnly(libs.flink.streaming)
    compileOnly(libs.flink.table.bridge)
    compileOnly(libs.flink.table.runtime)
    compileOnly(libs.flink.connector.base)

    implementation(libs.flink.connector.kafka)
    implementation(libs.flink.avro.registry) {
        // 레지스트리 클라이언트가 Confluent 판 Kafka 클라이언트를 끌고 온다. Kafka 커넥터가 정한 버전만 쓴다.
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
    implementation(libs.iceberg.flink)
    implementation(libs.iceberg.aws)
    // Iceberg의 카탈로그 로더가 Hadoop 설정 클래스를 요구한다.
    implementation(libs.hadoop.api)
    runtimeOnly(libs.hadoop.runtime)

    testImplementation(libs.flink.streaming)
    testImplementation(libs.flink.table.bridge)
    testImplementation(libs.flink.table.runtime)
    testImplementation(libs.flink.connector.base)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.test.utils)
    testRuntimeOnly(libs.log4j.slf4j)
    testRuntimeOnly(libs.log4j.core)
}

tasks.named<ShadowJar>("shadowJar") {
    archiveFileName = "bronze-behavior.jar"
    // AWS SDK 묶음 때문에 항목이 65535개를 넘는다.
    isZip64 = true
    // 여러 라이브러리가 같은 서비스 등록 파일을 가진다. 그 파일은 합치고 나머지 겹치는 파일은 처음 것만 싣는다.
    duplicatesStrategy = DuplicatesStrategy.INCLUDE
    mergeServiceFiles()
    filesNotMatching("META-INF/services/**") {
        duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    }
    manifest {
        attributes["Main-Class"] = "io.tidelake.streaming.bronzebehavior.BronzeBehaviorMain"
    }
}

// 진입점과 Kafka·레지스트리에 붙는 역직렬화는 실제 클러스터에서 검증한다(메인 레포 e2e).
tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) {
                exclude("**/BronzeBehaviorMain*", "**/function/RegistryAvroDeserializer*")
            }
        }),
    )
}
