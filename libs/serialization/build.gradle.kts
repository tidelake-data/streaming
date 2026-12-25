plugins {
    id("tidelake.java-conventions")
    `java-library`
    `java-test-fixtures`
}

// 고정한 contracts 커밋의 스키마와 예시를 빌드 때 받아 리소스로 싣는다. 형식을 손으로 다시 정의하지 않는다.
val contractsDir = providers.environmentVariable("CONTRACTS_DIR")
    .orElse(rootProject.layout.projectDirectory.dir("../contracts").asFile.absolutePath)
val contractsCommit = providers.fileContents(rootProject.layout.projectDirectory.file("contracts.lock"))
    .asText
    .map { text -> Regex("""commit\s*=\s*"([0-9a-f]{40})"""").find(text)!!.groupValues[1] }

fun fetchContracts(name: String, tree: String, into: String) =
    tasks.register<Exec>(name) {
        val target = layout.buildDirectory.dir("generated/$into/contracts")
        inputs.property("commit", contractsCommit)
        outputs.dir(target)
        commandLine(
            "sh", "-c",
            "rm -rf \"\$1\" && mkdir -p \"\$1\" && git -C \"\$2\" archive \"\$3\" \"\$4\" | tar -x -C \"\$1\"",
            "fetch", target.get().asFile.absolutePath, contractsDir.get(), contractsCommit.get(), tree,
        )
    }

val fetchContractSchemas = fetchContracts("fetchContractSchemas", "schemas", "contract-schemas")
// 계약의 예시 메시지는 생산자·소비자 테스트의 공통 입력이다. 테스트 픽스처로 다른 모듈에 내준다.
val fetchContractExamples = fetchContracts("fetchContractExamples", "examples", "contract-examples")
// 테이블과 스키마의 연결, 테이블의 키(tables.toml).
val fetchContractTables = fetchContracts("fetchContractTables", "tables.toml", "contract-tables")
// 원천 테이블의 토픽·기본 키·컬럼 타입(sources.toml)과 토픽의 스키마(topics.toml).
val fetchContractSources = fetchContracts("fetchContractSources", "sources.toml", "contract-sources")
val fetchContractTopics = fetchContracts("fetchContractTopics", "topics.toml", "contract-topics")

sourceSets.main {
    resources.srcDir(files(layout.buildDirectory.dir("generated/contract-schemas")).builtBy(fetchContractSchemas))
    resources.srcDir(files(layout.buildDirectory.dir("generated/contract-tables")).builtBy(fetchContractTables))
    resources.srcDir(files(layout.buildDirectory.dir("generated/contract-sources")).builtBy(fetchContractSources))
    resources.srcDir(files(layout.buildDirectory.dir("generated/contract-topics")).builtBy(fetchContractTopics))
}

sourceSets.testFixtures {
    resources.srcDir(files(layout.buildDirectory.dir("generated/contract-examples")).builtBy(fetchContractExamples))
}

dependencies {
    api(libs.avro)
    // 스키마 레지스트리 클라이언트를 이 묶음에서 받는다.
    implementation(libs.flink.avro.registry) {
        // 레지스트리 클라이언트가 Confluent 판 Kafka 클라이언트를 끌고 온다. Kafka 커넥터가 정한 버전만 쓴다.
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }

    // 예시(JSON)를 읽는 Jackson은 Avro가 가져온다.
    testFixturesApi(libs.avro)
}

// 레지스트리에 붙는 어댑터는 실제 클러스터에서 검증한다(메인 레포 e2e).
tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    classDirectories.setFrom(
        files(classDirectories.files.map { fileTree(it) { exclude("**/RegistrySchemas*") } }),
    )
}
