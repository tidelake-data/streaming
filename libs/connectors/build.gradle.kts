plugins {
    id("tidelake.java-conventions")
    `java-library`
}

dependencies {
    // Flink 배포판에 이미 들어 있어 잡 jar에는 싣지 않는다.
    compileOnly(libs.flink.streaming)
    compileOnly(libs.flink.connector.base)

    // 계약의 스키마를 읽는 규칙을 같이 쓴다.
    api(project(":libs:serialization"))
    api(libs.flink.connector.kafka)
    api(libs.iceberg.flink)
    // Iceberg의 카탈로그 로더가 Hadoop 설정 클래스를 요구한다.
    api(libs.hadoop.api)

    testImplementation(libs.flink.streaming)
    testImplementation(libs.flink.connector.base)
    testRuntimeOnly(libs.hadoop.runtime)
}
