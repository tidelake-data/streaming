package io.tidelake.streaming.silverbehavior;

import io.tidelake.streaming.connectors.CatalogSettings;
import io.tidelake.streaming.connectors.KafkaSettings;
import io.tidelake.streaming.silverbehavior.model.Limits;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** 이 잡의 설정. 진입점에서 환경변수로 한 번 읽는다. 이름은 레포의 .env.example에 있다. */
record SilverBehaviorConfig(
    KafkaSettings kafka, Topics topics, Registry registry, CatalogSettings catalog, Timing timing) {

  /** bronze 행의 원본이 있는 토픽(격리 레코드에 적는다)과 걸러 낸 이벤트를 보낼 격리 토픽. */
  record Topics(String source, String dlq) {}

  record Registry(String url, String user, String password) {}

  /**
   * 시간에 관한 설정.
   *
   * @param checkpointInterval silver에 보이기까지의 지연이 이 간격이다
   * @param monitorInterval bronze에 새 스냅숏이 생겼는지 확인하는 주기
   * @param limits 판정에 쓰는 기간
   */
  record Timing(Duration checkpointInterval, Duration monitorInterval, Limits limits) {}

  private static final List<String> REQUIRED =
      List.of(
          "KAFKA_BOOTSTRAP_SERVERS",
          "KAFKA_TOPIC",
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

  static SilverBehaviorConfig fromEnv(Map<String, String> env) {
    List<String> missing = REQUIRED.stream().filter(name -> isBlank(env.get(name))).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("missing environment variables: " + missing);
    }
    return new SilverBehaviorConfig(
        new KafkaSettings(
            env.get("KAFKA_BOOTSTRAP_SERVERS"), env.get("KAFKA_USER"), env.get("KAFKA_PASSWORD")),
        new Topics(env.get("KAFKA_TOPIC"), env.get("KAFKA_DLQ_TOPIC")),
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
        new Timing(
            seconds(env, "CHECKPOINT_INTERVAL_SECONDS", 10),
            seconds(env, "MONITOR_INTERVAL_SECONDS", 5),
            new Limits(
                seconds(env, "FUTURE_TOLERANCE_SECONDS", 300),
                seconds(env, "DEDUP_PERIOD_SECONDS", 3600),
                seconds(env, "OUT_OF_ORDERNESS_SECONDS", 60))));
  }

  private static Duration seconds(Map<String, String> env, String name, long fallback) {
    return Duration.ofSeconds(Long.parseLong(env.getOrDefault(name, Long.toString(fallback))));
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}
