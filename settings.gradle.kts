plugins {
    // 고정한 Java 버전의 JDK가 없으면 내려받는다.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "streaming"

// 잡 하나가 모듈 하나다. 둘 이상의 잡이 쓰는 코드만 libs/ 아래 모듈로 올린다.
include("libs:serialization")
include("libs:connectors")
include("jobs:bronze-behavior")
include("jobs:silver-behavior")
include("jobs:gold-behavior")
include("jobs:silver-products")
