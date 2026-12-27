package io.tidelake.streaming.cdctables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CdcTablesConfigTest {
  private static Map<String, String> env() {
    Map<String, String> env = new HashMap<>();
    env.put("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093");
    env.put("CDC_SOURCES", "commerce.public.products, commerce.public.orders");
    env.put("KAFKA_GROUP_ID", "streaming-cdc-tables");
    env.put("KAFKA_DLQ_TOPIC", "commerce.cdc.dlq.v1");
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
    CdcTablesConfig config = CdcTablesConfig.fromEnv(env());

    assertThat(config.sources())
        .containsExactly("commerce.public.products", "commerce.public.orders");
    assertThat(config.groupId()).isEqualTo("streaming-cdc-tables");
    assertThat(config.dlqTopic()).isEqualTo("commerce.cdc.dlq.v1");
    assertThat(config.kafka().bootstrapServers()).isEqualTo("kafka:9093");
    assertThat(config.registry())
        .isEqualTo(
            new CdcTablesConfig.Registry("https://registry:8081", "streaming", "registry-secret"));
    assertThat(config.checkpointInterval()).isEqualTo(Duration.ofSeconds(10));
    assertThat(config.catalog().storage().region()).isEqualTo("us-east-1");
  }

  @Test
  void readsOptionalSettings() {
    Map<String, String> env = env();
    env.put("CHECKPOINT_INTERVAL_SECONDS", "3");
    env.put("S3_REGION", "ap-northeast-2");

    CdcTablesConfig config = CdcTablesConfig.fromEnv(env);

    assertThat(config.checkpointInterval()).isEqualTo(Duration.ofSeconds(3));
    assertThat(config.catalog().storage().region()).isEqualTo("ap-northeast-2");
  }

  @Test
  void namesEveryMissingSetting() {
    Map<String, String> env = env();
    env.remove("CDC_SOURCES");
    env.remove("KAFKA_DLQ_TOPIC");
    env.put("S3_SECRET_KEY", " ");

    assertThatThrownBy(() -> CdcTablesConfig.fromEnv(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("CDC_SOURCES")
        .hasMessageContaining("KAFKA_DLQ_TOPIC")
        .hasMessageContaining("S3_SECRET_KEY");
  }

  @Test
  void refusesAnEmptyOrRepeatedSourceList() {
    for (String sources : new String[] {" , ", "a.b.c,a.b.c"}) {
      Map<String, String> env = env();
      env.put("CDC_SOURCES", sources);

      assertThatThrownBy(() -> CdcTablesConfig.fromEnv(env))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("CDC_SOURCES");
    }
  }
}
