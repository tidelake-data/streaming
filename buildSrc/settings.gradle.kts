// 빌드 플러그인의 버전도 루트의 버전 목록에서 읽는다.
dependencyResolutionManagement {
    versionCatalogs {
        create("libs") {
            from(files("../gradle/libs.versions.toml"))
        }
    }
}
