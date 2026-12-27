package io.tidelake.streaming.goldbehavior;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.connectors.ClickHouseSettings;
import io.tidelake.streaming.goldbehavior.model.Limits;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class GoldBehaviorConfigTest {
  private static Map<String, String> env() {
    Map<String, String> env = new HashMap<>();
    env.put("CATALOG_URI", "https://polaris:8181/api/catalog");
    env.put("CATALOG_WAREHOUSE", "lakehouse");
    env.put("CATALOG_CLIENT_ID", "client");
    env.put("CATALOG_CLIENT_SECRET", "catalog-secret");
    env.put("S3_ENDPOINT", "https://s3:8333");
    env.put("S3_ACCESS_KEY", "access");
    env.put("S3_SECRET_KEY", "s3-secret");
    env.put("CLICKHOUSE_URL", "https://clickhouse:8443");
    env.put("CLICKHOUSE_USER", "streaming");
    env.put("CLICKHOUSE_PASSWORD", "clickhouse-secret");
    return env;
  }

  @Test
  @DisplayName(
      "[GOLD-R5] [GOLD-R8] [ENRICH-R7] 기본은 구간 1분, 내보내기 주기 5초, 허용 기간 1시간, 세션 보존 1시간 30분, 순서 어긋남 1분, 보정 기간 10분이다")
  void readsEverySettingAndDefaults() {
    GoldBehaviorConfig config = GoldBehaviorConfig.fromEnv(env());

    assertThat(config.catalog().rest().warehouse()).isEqualTo("lakehouse");
    assertThat(config.catalog().storage().region()).isEqualTo("us-east-1");
    assertThat(config.clickhouse())
        .isEqualTo(
            new ClickHouseSettings("https://clickhouse:8443", "streaming", "clickhouse-secret"));
    assertThat(config.timing())
        .isEqualTo(new GoldBehaviorConfig.Timing(Duration.ofSeconds(10), Duration.ofSeconds(5)));
    assertThat(config.aggregation())
        .isEqualTo(
            new GoldBehaviorConfig.Aggregation(
                new Limits(
                    Duration.ofMinutes(1),
                    Duration.ofHours(1),
                    Duration.ofMinutes(90),
                    Duration.ofDays(1),
                    Duration.ofMinutes(1)),
                Duration.ofSeconds(1),
                Duration.ofSeconds(5),
                0,
                Duration.ofMinutes(10)));
  }

  @Test
  @DisplayName("[GOLD-R5] [GOLD-R8] [ENRICH-R7] 수치는 환경변수로 바꿀 수 있다")
  void readsOptionalSettings() {
    Map<String, String> env = env();
    env.put("S3_REGION", "ap-northeast-2");
    env.put("CHECKPOINT_INTERVAL_SECONDS", "30");
    env.put("MONITOR_INTERVAL_SECONDS", "2");
    env.put("WINDOW_SECONDS", "300");
    env.put("LATENESS_SECONDS", "7200");
    env.put("SESSION_RETENTION_SECONDS", "9000");
    env.put("SESSION_MEMORY_SECONDS", "172800");
    env.put("OUT_OF_ORDERNESS_SECONDS", "120");
    env.put("PARTIAL_INTERVAL_SECONDS", "2");
    env.put("EXPORT_INTERVAL_SECONDS", "10");
    env.put("SKEW_BUCKETS", "8");
    env.put("CORRECTION_SECONDS", "1200");

    GoldBehaviorConfig config = GoldBehaviorConfig.fromEnv(env);

    assertThat(config.catalog().storage().region()).isEqualTo("ap-northeast-2");
    assertThat(config.timing())
        .isEqualTo(new GoldBehaviorConfig.Timing(Duration.ofSeconds(30), Duration.ofSeconds(2)));
    assertThat(config.aggregation())
        .isEqualTo(
            new GoldBehaviorConfig.Aggregation(
                new Limits(
                    Duration.ofMinutes(5),
                    Duration.ofHours(2),
                    Duration.ofMinutes(150),
                    Duration.ofDays(2),
                    Duration.ofMinutes(2)),
                Duration.ofSeconds(2),
                Duration.ofSeconds(10),
                8,
                Duration.ofMinutes(20)));
  }

  @Test
  @DisplayName("[GOLD-R9] 분산 번호의 수는 정하지 않으면 병렬도의 4배이고, 정하면 그 값이다")
  void skewBucketsDefaultToFourTimesTheParallelism() {
    Map<String, String> fixed = env();
    fixed.put("SKEW_BUCKETS", "8");

    GoldBehaviorTopology.Settings byDefault = GoldBehaviorConfig.fromEnv(env()).settings(4);

    assertThat(byDefault.buckets()).isEqualTo(16);
    assertThat(byDefault.exportInterval()).isEqualTo(Duration.ofSeconds(5));
    assertThat(byDefault.partialInterval()).isEqualTo(Duration.ofSeconds(1));
    assertThat(byDefault.limits().window()).isEqualTo(Duration.ofMinutes(1));
    assertThat(byDefault.correction()).isEqualTo(Duration.ofMinutes(10));
    assertThat(GoldBehaviorConfig.fromEnv(fixed).settings(4).buckets()).isEqualTo(8);
  }

  @Test
  @DisplayName("[GOLD-R1] 필요한 환경변수가 없거나 비어 있으면 그 이름을 모두 알리고 시작하지 않는다")
  void rejectsMissingSettings() {
    Map<String, String> env = env();
    env.remove("CLICKHOUSE_URL");
    env.put("CLICKHOUSE_PASSWORD", " ");
    env.remove("CATALOG_URI");

    assertThatThrownBy(() -> GoldBehaviorConfig.fromEnv(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("CLICKHOUSE_URL")
        .hasMessageContaining("CLICKHOUSE_PASSWORD")
        .hasMessageContaining("CATALOG_URI");
  }

  @Test
  @DisplayName("[GOLD-R9] 분산 번호의 수가 음수이면 시작하지 않는다")
  void rejectsNegativeSkewBuckets() {
    Map<String, String> env = env();
    env.put("SKEW_BUCKETS", "-1");

    assertThatThrownBy(() -> GoldBehaviorConfig.fromEnv(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("SKEW_BUCKETS");
  }
}
