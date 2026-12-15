package io.tidelake.streaming.bronzebehavior;

import io.tidelake.streaming.connectors.CatalogSettings;
import io.tidelake.streaming.connectors.KafkaSettings;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** 이 잡의 설정. 진입점에서 환경변수로 한 번 읽는다. 이름은 레포의 .env.example에 있다. */
record BronzeBehaviorConfig(
    KafkaSettings kafka,
    Topics topics,
    Registry registry,
    CatalogSettings catalog,
    Duration checkpointInterval) {

  /** 읽는 토픽과 컨슈머 그룹, 읽지 못한 메시지를 보낼 격리 토픽. */
  record Topics(String source, String groupId, String dlq) {}

  record Registry(String url, String user, String password) {}

  private static final List<String> REQUIRED =
      List.of(
          "KAFKA_BOOTSTRAP_SERVERS",
          "KAFKA_TOPIC",
          "KAFKA_DLQ_TOPIC",
          "KAFKA_GROUP_ID",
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

  static BronzeBehaviorConfig fromEnv(Map<String, String> env) {
    List<String> missing = REQUIRED.stream().filter(name -> isBlank(env.get(name))).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("missing environment variables: " + missing);
    }
    return new BronzeBehaviorConfig(
        new KafkaSettings(
            env.get("KAFKA_BOOTSTRAP_SERVERS"), env.get("KAFKA_USER"), env.get("KAFKA_PASSWORD")),
        new Topics(env.get("KAFKA_TOPIC"), env.get("KAFKA_GROUP_ID"), env.get("KAFKA_DLQ_TOPIC")),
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

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}
