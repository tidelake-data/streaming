package io.tidelake.streaming.silverbehavior;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.silverbehavior.model.Limits;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SilverBehaviorConfigTest {
  private static Map<String, String> env() {
    Map<String, String> env = new HashMap<>();
    env.put("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093");
    env.put("KAFKA_TOPIC", "commerce.behavior.v1");
    env.put("KAFKA_DLQ_TOPIC", "commerce.behavior.dlq.v1");
    env.put("KAFKA_USER", "streaming");
    env.put("KAFKA_PASSWORD", "kafka-secret");
    env.put("SCHEMA_REGISTRY_URL", "https://registry:8081");
    env.put("SCHEMA_REGISTRY_USER", "streaming");
    env.put("SCHEMA_REGISTRY_PASSWORD", "registry-secret");
    env.put("CATALOG_URI", "https://polaris:8181/api/catalog");
    env.put("CATALOG_WAREHOUSE", "lakehouse");
    env.put("CATALOG_CLIENT_ID", "client");
    env.put("CATALOG_CLIENT_SECRET", "catalog-secret");
    env.put("S3_ENDPOINT", "https://s3:8333");
    env.put("S3_ACCESS_KEY", "access");
    env.put("S3_SECRET_KEY", "s3-secret");
    return env;
  }

  @Test
  @DisplayName("[SILVER-R4] 판정 기간의 기본값은 미래 5분, 중복 판정 1시간, 순서 어긋남 1분이다")
  void readsEverySettingAndDefaults() {
    SilverBehaviorConfig config = SilverBehaviorConfig.fromEnv(env());

    assertThat(config.topics())
        .isEqualTo(
            new SilverBehaviorConfig.Topics("commerce.behavior.v1", "commerce.behavior.dlq.v1"));
    assertThat(config.kafka().bootstrapServers()).isEqualTo("kafka:9093");
    assertThat(config.registry())
        .isEqualTo(
            new SilverBehaviorConfig.Registry(
                "https://registry:8081", "streaming", "registry-secret"));
    assertThat(config.catalog().rest().warehouse()).isEqualTo("lakehouse");
    assertThat(config.catalog().storage().region()).isEqualTo("us-east-1");
    assertThat(config.timing())
        .isEqualTo(
            new SilverBehaviorConfig.Timing(
                Duration.ofSeconds(10),
                Duration.ofSeconds(5),
                new Limits(Duration.ofMinutes(5), Duration.ofHours(1), Duration.ofMinutes(1))));
  }

  @Test
  @DisplayName("[SILVER-R4] 판정 기간과 확인 주기는 환경변수로 바꿀 수 있다")
  void readsOptionalTimingSettings() {
    Map<String, String> env = env();
    env.put("CHECKPOINT_INTERVAL_SECONDS", "30");
    env.put("MONITOR_INTERVAL_SECONDS", "2");
    env.put("FUTURE_TOLERANCE_SECONDS", "60");
    env.put("DEDUP_PERIOD_SECONDS", "600");
    env.put("OUT_OF_ORDERNESS_SECONDS", "10");
    env.put("S3_REGION", "ap-northeast-2");

    SilverBehaviorConfig config = SilverBehaviorConfig.fromEnv(env);

    assertThat(config.timing())
        .isEqualTo(
            new SilverBehaviorConfig.Timing(
                Duration.ofSeconds(30),
                Duration.ofSeconds(2),
                new Limits(Duration.ofMinutes(1), Duration.ofMinutes(10), Duration.ofSeconds(10))));
    assertThat(config.catalog().storage().region()).isEqualTo("ap-northeast-2");
  }

  @Test
  void failsListingEveryMissingVariable() {
    Map<String, String> env = env();
    env.remove("KAFKA_DLQ_TOPIC");
    env.put("CATALOG_URI", " ");

    assertThatThrownBy(() -> SilverBehaviorConfig.fromEnv(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("KAFKA_DLQ_TOPIC")
        .hasMessageContaining("CATALOG_URI");
  }
}
