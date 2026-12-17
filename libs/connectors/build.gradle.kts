plugins {
    id("tidelake.java-conventions")
    `java-library`
    `java-test-fixtures`
}

dependencies {
    // Flink 배포판에 이미 들어 있어 잡 jar에는 싣지 않는다.
    compileOnly(libs.flink.streaming)
    compileOnly(libs.flink.connector.base)
    compileOnly(libs.flink.table.runtime)

    // 계약의 스키마를 읽는 규칙을 같이 쓴다.
    api(project(":libs:serialization"))
    api(libs.flink.connector.kafka)
    api(libs.iceberg.flink)
    // Iceberg의 카탈로그 로더가 Hadoop 설정 클래스를 요구한다.
    api(libs.hadoop.api)
    // 묶음(all)에 ClickHouse 클라이언트가 들어 있다. 다른 분류의 jar는 배포되지 않는다.
    api(variantOf(libs.clickhouse.flink) { classifier("all") })

    // 격리 토픽 대신 쓰는 sink를 잡의 테스트에 내준다.
    testFixturesCompileOnly(libs.flink.streaming)

    testImplementation(libs.flink.streaming)
    testImplementation(libs.flink.connector.base)
    testImplementation(libs.flink.table.runtime)
    testRuntimeOnly(libs.log4j.slf4j)
    testRuntimeOnly(libs.log4j.core)
    testRuntimeOnly(libs.hadoop.runtime)
}

// ClickHouse에 붙는 어댑터는 실제 클러스터에서 검증한다(메인 레포 e2e).
tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    classDirectories.setFrom(
        files(classDirectories.files.map { fileTree(it) { exclude("**/ClickHouseSinks*") } }),
    )
}
