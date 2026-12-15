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

    assertThat(config.kafka().topic()).isEqualTo("commerce.behavior.v1");
    assertThat(config.checkpointInterval()).isEqualTo(Duration.ofSeconds(10));
    assertThat(config.storage().region()).isEqualTo("us-east-1");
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
  void kafkaClientUsesTlsAndScram() {
    var properties = BronzeBehaviorConfig.fromEnv(env()).kafka().clientProperties();

    assertThat(properties.getProperty("security.protocol")).isEqualTo("SASL_SSL");
    assertThat(properties.getProperty("sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
    assertThat(properties.getProperty("sasl.jaas.config"))
        .contains("username=\"streaming\"")
        .contains("password=\"kafka-secret\"");
  }

  @Test
  void registryClientUsesBasicAuth() {
    assertThat(BronzeBehaviorConfig.fromEnv(env()).registry().clientConfig())
        .containsEntry("basic.auth.credentials.source", "USER_INFO")
        .containsEntry("basic.auth.user.info", "streaming:registry-secret");
  }

  @Test
  void catalogUsesRestWithOwnS3Keys() {
    Map<String, String> env = env();
    env.put("CHECKPOINT_INTERVAL_SECONDS", "30");
    env.put("S3_REGION", "ap-northeast-2");
    BronzeBehaviorConfig config = BronzeBehaviorConfig.fromEnv(env);

    assertThat(config.checkpointInterval()).isEqualTo(Duration.ofSeconds(30));
    assertThat(config.catalogProperties())
        .containsEntry("uri", "https://polaris:8181/api/catalog")
        .containsEntry("warehouse", "lakehouse")
        .containsEntry("credential", "client:catalog-secret")
        .containsEntry("oauth2-server-uri", "https://polaris:8181/api/catalog/v1/oauth/tokens")
        .containsEntry("io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .containsEntry("s3.endpoint", "https://s3:8333")
        .containsEntry("s3.path-style-access", "true")
        .containsEntry("s3.access-key-id", "access")
        .containsEntry("s3.secret-access-key", "s3-secret")
        .containsEntry("client.region", "ap-northeast-2");
  }
}
