package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.connectors.CatalogSettings;
import io.tidelake.streaming.connectors.ClickHouseSettings;
import io.tidelake.streaming.goldbehavior.model.Limits;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** 이 잡의 설정. 진입점에서 환경변수로 한 번 읽는다. 이름은 레포의 .env.example에 있다. */
record GoldBehaviorConfig(
    CatalogSettings catalog,
    ClickHouseSettings clickhouse,
    Timing timing,
    Aggregation aggregation) {

  /**
   * 읽기와 커밋의 주기.
   *
   * @param checkpointInterval Iceberg gold에 보이기까지의 지연이 이 간격이다
   * @param monitorInterval silver에 새 스냅숏이 생겼는지 확인하는 주기
   */
  record Timing(Duration checkpointInterval, Duration monitorInterval) {}

  /**
   * 집계의 수치(메인 레포 spec 005의 "규칙과 수치").
   *
   * @param partialInterval 1차 집계가 부분 합을 내보내는 주기
   * @param exportInterval 바뀐 키의 값을 내보내는 주기
   * @param skewBuckets 분산 번호의 수. 0이면 병렬도의 4배를 쓴다
   * @param correction 상품 판이 늦게 와도 앞서 낸 카테고리 몫을 고치는 기간(ENRICH-R7)
   */
  record Aggregation(
      Limits limits,
      Duration partialInterval,
      Duration exportInterval,
      int skewBuckets,
      Duration correction) {}

  /** 병렬도에 맞춘 토폴로지의 설정. */
  GoldBehaviorTopology.Settings settings(int parallelism) {
    int buckets =
        aggregation.skewBuckets() == 0
            ? BUCKETS_PER_PARALLELISM * parallelism
            : aggregation.skewBuckets();
    return new GoldBehaviorTopology.Settings(
        aggregation.limits(),
        aggregation.partialInterval(),
        aggregation.exportInterval(),
        buckets,
        aggregation.correction());
  }

  // 분산 번호가 병렬도보다 넉넉해야 몰린 키가 병렬 작업에 고르게 나뉜다(메인 레포 설계 005).
  private static final int BUCKETS_PER_PARALLELISM = 4;

  private static final List<String> REQUIRED =
      List.of(
          "CATALOG_URI",
          "CATALOG_WAREHOUSE",
          "CATALOG_CLIENT_ID",
          "CATALOG_CLIENT_SECRET",
          "S3_ENDPOINT",
          "S3_ACCESS_KEY",
          "S3_SECRET_KEY",
          "CLICKHOUSE_URL",
          "CLICKHOUSE_USER",
          "CLICKHOUSE_PASSWORD");

  static GoldBehaviorConfig fromEnv(Map<String, String> env) {
    List<String> missing = REQUIRED.stream().filter(name -> isBlank(env.get(name))).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("missing environment variables: " + missing);
    }
    int skewBuckets = Integer.parseInt(env.getOrDefault("SKEW_BUCKETS", "0"));
    if (skewBuckets < 0) {
      throw new IllegalArgumentException("SKEW_BUCKETS must not be negative: " + skewBuckets);
    }
    return new GoldBehaviorConfig(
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
        new ClickHouseSettings(
            env.get("CLICKHOUSE_URL"), env.get("CLICKHOUSE_USER"), env.get("CLICKHOUSE_PASSWORD")),
        new Timing(
            seconds(env, "CHECKPOINT_INTERVAL_SECONDS", 10),
            seconds(env, "MONITOR_INTERVAL_SECONDS", 5)),
        new Aggregation(
            new Limits(
                seconds(env, "WINDOW_SECONDS", 60),
                seconds(env, "LATENESS_SECONDS", 3600),
                seconds(env, "SESSION_RETENTION_SECONDS", 5400),
                seconds(env, "SESSION_MEMORY_SECONDS", 86_400),
                seconds(env, "OUT_OF_ORDERNESS_SECONDS", 60)),
            seconds(env, "PARTIAL_INTERVAL_SECONDS", 1),
            seconds(env, "EXPORT_INTERVAL_SECONDS", 5),
            skewBuckets,
            seconds(env, "CORRECTION_SECONDS", 600)));
  }

  private static Duration seconds(Map<String, String> env, String name, long fallback) {
    return Duration.ofSeconds(Long.parseLong(env.getOrDefault(name, Long.toString(fallback))));
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}
