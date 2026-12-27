package io.tidelake.streaming.cdctables;

import io.tidelake.streaming.connectors.CatalogSettings;
import io.tidelake.streaming.connectors.KafkaSettings;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * 이 잡의 설정. 진입점에서 환경변수로 한 번 읽는다. 이름은 레포의 .env.example에 있다.
 *
 * @param dlqTopic 해독할 수 없거나 규칙을 어긴 변경 레코드를 보낼 격리 토픽(CDCOPS-R1, R2)
 */
record CdcTablesConfig(
    KafkaSettings kafka,
    List<String> sources,
    String groupId,
    String dlqTopic,
    Registry registry,
    CatalogSettings catalog,
    Duration checkpointInterval) {

  CdcTablesConfig {
    sources = List.copyOf(sources);
  }

  record Registry(String url, String user, String password) {}

  private static final List<String> REQUIRED =
      List.of(
          "KAFKA_BOOTSTRAP_SERVERS",
          "CDC_SOURCES",
          "KAFKA_GROUP_ID",
          "KAFKA_DLQ_TOPIC",
          "KAFKA_USER",
          "KAFKA_PASSWORD",
          "SCHEMA_REGISTRY_URL",
          "SCHEMA_REGISTRY_USER",
          "SCHEMA_REGISTRY_PASSWORD",
          "CATALOG_URI",
          "CATALOG_WAREHOUSE",
          "CATALOG_CLIENT_ID",
          "CATALOG_CLIENT_SECRET",
          "S3_ENDPOINT",
          "S3_ACCESS_KEY",
          "S3_SECRET_KEY");

  static CdcTablesConfig fromEnv(Map<String, String> env) {
    List<String> missing = REQUIRED.stream().filter(name -> isBlank(env.get(name))).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("missing environment variables: " + missing);
    }
    return new CdcTablesConfig(
        new KafkaSettings(
            env.get("KAFKA_BOOTSTRAP_SERVERS"), env.get("KAFKA_USER"), env.get("KAFKA_PASSWORD")),
        sources(env.get("CDC_SOURCES")),
        env.get("KAFKA_GROUP_ID"),
        env.get("KAFKA_DLQ_TOPIC"),
        new Registry(
            env.get("SCHEMA_REGISTRY_URL"),
            env.get("SCHEMA_REGISTRY_USER"),
            env.get("SCHEMA_REGISTRY_PASSWORD")),
        new CatalogSettings(
            new CatalogSettings.Rest(
                env.get("CATALOG_URI"),
                env.get("CATALOG_WAREHOUSE"),
                env.get("CATALOG_CLIENT_ID"),
                env.get("CATALOG_CLIENT_SECRET")),
            new CatalogSettings.ObjectStorage(
                env.get("S3_ENDPOINT"),
                env.get("S3_ACCESS_KEY"),
                env.get("S3_SECRET_KEY"),
                env.getOrDefault("S3_REGION", "us-east-1"))),
        Duration.ofSeconds(Long.parseLong(env.getOrDefault("CHECKPOINT_INTERVAL_SECONDS", "10"))));
  }

  /** 쉼표로 나눈 원천 이름(계약의 sources.toml에 있는 이름). 같은 이름을 두 번 적으면 받지 않는다. */
  private static List<String> sources(String text) {
    List<String> names =
        Arrays.stream(text.split(",")).map(String::strip).filter(name -> !name.isEmpty()).toList();
    if (names.isEmpty() || names.stream().distinct().count() != names.size()) {
      throw new IllegalArgumentException("CDC_SOURCES must list distinct sources: " + text);
    }
    return names;
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}
