// 모든 모듈이 같이 쓰는 설정: Java 버전, 포맷, 정적 분석, 테스트, 커버리지 하한.
import net.ltgt.gradle.errorprone.errorprone

plugins {
    java
    jacoco
    id("com.diffplug.spotless")
    id("net.ltgt.errorprone")
}

val libs = the<VersionCatalogsExtension>().named("libs")

fun version(name: String): String = libs.findVersion(name).get().requiredVersion

fun library(name: String) = libs.findLibrary(name).get()

repositories {
    mavenCentral()
    // 스키마 레지스트리 클라이언트는 Confluent 저장소에만 있다.
    maven("https://packages.confluent.io/maven/") {
        content { includeGroupByRegex("io\\.confluent.*") }
    }
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(version("build-jdk"))
    }
}

dependencies {
    "errorprone"(library("errorprone-core"))
    "testImplementation"(platform(library("junit-bom")))
    "testImplementation"(library("junit-jupiter"))
    "testImplementation"(library("assertj"))
    "testImplementation"(library("archunit"))
    "testRuntimeOnly"(library("junit-launcher"))
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    // 컴파일러는 새 JDK로 돌지만 문법, API, 바이트코드는 잡이 도는 Java 버전으로 제한한다.
    options.release = version("java").toInt()
    // 경고를 오류로 다룬다. 애너테이션 처리기 안내(processing)는 코드 문제가 아니라 뺀다.
    options.compilerArgs.addAll(listOf("-Xlint:all,-processing", "-Werror"))
    options.errorprone.disableWarningsInGeneratedCode = true
}

spotless {
    java {
        googleJavaFormat(version("google-java-format"))
        removeUnusedImports()
    }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    // 테스트는 잡이 도는 Java 버전으로 실행한다.
    javaLauncher = javaToolchains.launcherFor {
        languageVersion = JavaLanguageVersion.of(version("java"))
    }
    // Flink와 Iceberg가 내부 API에 리플렉션으로 접근한다.
    jvmArgs(
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
    )
    finalizedBy(tasks.named("jacocoTestReport"))
}

// 커버리지 하한(줄과 분기). 낮추려면 메인 레포의 기준 변경 절차를 따른다.
tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    dependsOn(tasks.named("test"))
    violationRules {
        rule {
            limit {
                counter = "LINE"
                minimum = "0.85".toBigDecimal()
            }
            limit {
                counter = "BRANCH"
                minimum = "0.85".toBigDecimal()
            }
        }
    }
}

tasks.named("check") {
    dependsOn(tasks.named("jacocoTestCoverageVerification"))
}
