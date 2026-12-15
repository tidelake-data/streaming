package io.tidelake.streaming.bronzebehavior;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class BronzeBehaviorConfigTest {
  private static Map<String, String> env() {
    Map<String, String> env = new HashMap<>();
    env.put("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093");
    env.put("KAFKA_TOPIC", "commerce.behavior.v1");
    env.put("KAFKA_DLQ_TOPIC", "commerce.behavior.dlq.v1");
    env.put("KAFKA_GROUP_ID", "streaming-bronze-behavior");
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
  void readsEverySettingAndDefaults() {
    BronzeBehaviorConfig config = BronzeBehaviorConfig.fromEnv(env());

    assertThat(config.topics())
        .isEqualTo(
            new BronzeBehaviorConfig.Topics(
                "commerce.behavior.v1", "streaming-bronze-behavior", "commerce.behavior.dlq.v1"));
    assertThat(config.kafka().bootstrapServers()).isEqualTo("kafka:9093");
    assertThat(config.kafka().user()).isEqualTo("streaming");
    assertThat(config.registry())
        .isEqualTo(
            new BronzeBehaviorConfig.Registry(
                "https://registry:8081", "streaming", "registry-secret"));
    assertThat(config.checkpointInterval()).isEqualTo(Duration.ofSeconds(10));
    assertThat(config.catalog().storage().region()).isEqualTo("us-east-1");
  }

  @Test
  void failsListingEveryMissingVariable() {
    Map<String, String> env = env();
    env.remove("KAFKA_PASSWORD");
    env.put("S3_ENDPOINT", " ");

    assertThatThrownBy(() -> BronzeBehaviorConfig.fromEnv(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("KAFKA_PASSWORD")
        .hasMessageContaining("S3_ENDPOINT");
  }

  @Test
  void readsCatalogStorageAndOptionalSettings() {
    Map<String, String> env = env();
    env.put("CHECKPOINT_INTERVAL_SECONDS", "30");
    env.put("S3_REGION", "ap-northeast-2");
    BronzeBehaviorConfig config = BronzeBehaviorConfig.fromEnv(env);

    assertThat(config.checkpointInterval()).isEqualTo(Duration.ofSeconds(30));
    assertThat(config.catalog().rest().uri()).isEqualTo("https://polaris:8181/api/catalog");
    assertThat(config.catalog().rest().clientId()).isEqualTo("client");
    assertThat(config.catalog().storage().endpoint()).isEqualTo("https://s3:8333");
    assertThat(config.catalog().storage().region()).isEqualTo("ap-northeast-2");
  }
}
