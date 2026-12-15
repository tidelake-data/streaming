import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar

plugins {
    id("tidelake.java-conventions")
    id("com.gradleup.shadow")
}

dependencies {
    // Flink 배포판에 이미 들어 있어 잡 jar에는 싣지 않는다.
    compileOnly(libs.flink.streaming)
    compileOnly(libs.flink.table.bridge)
    compileOnly(libs.flink.table.runtime)
    compileOnly(libs.flink.connector.base)

    // 계약 스키마와 전송 형식, Kafka·Iceberg 접속 조립은 잡들이 같이 쓴다.
    implementation(project(":libs:serialization"))
    implementation(project(":libs:connectors"))
    implementation(libs.iceberg.aws)
    runtimeOnly(libs.hadoop.runtime)

    testImplementation(testFixtures(project(":libs:serialization")))
    testImplementation(testFixtures(project(":libs:connectors")))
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

// 진입점은 실제 클러스터에서 검증한다(메인 레포 e2e).
tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) {
                exclude("**/BronzeBehaviorMain*")
            }
        }),
    )
}
