package io.tidelake.streaming.bronzebehavior;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** 이 잡의 설정. 진입점에서 환경변수로 한 번 읽는다. 이름은 레포의 .env.example에 있다. */
record BronzeBehaviorConfig(
    Kafka kafka,
    Registry registry,
    Catalog catalog,
    ObjectStorage storage,
    Duration checkpointInterval) {

  record Kafka(
      String bootstrapServers, String topic, String groupId, String user, String password) {
    /** TLS와 SCRAM으로 붙는다. 브로커의 CA는 JVM의 신뢰 저장소에 있어야 한다. */
    Properties clientProperties() {
      Properties properties = new Properties();
      properties.setProperty("security.protocol", "SASL_SSL");
      properties.setProperty("sasl.mechanism", "SCRAM-SHA-512");
      properties.setProperty(
          "sasl.jaas.config",
          "org.apache.kafka.common.security.scram.ScramLoginModule required username=\""
              + user
              + "\" password=\""
              + password
              + "\";");
      return properties;
    }
  }

  record Registry(String url, String user, String password) {
    Map<String, String> clientConfig() {
      return Map.of(
          "basic.auth.credentials.source",
          "USER_INFO",
          "basic.auth.user.info",
          user + ":" + password);
    }
  }

  record Catalog(String uri, String warehouse, String clientId, String clientSecret) {}

  record ObjectStorage(String endpoint, String accessKey, String secretKey, String region) {}

  private static final List<String> REQUIRED =
      List.of(
          "KAFKA_BOOTSTRAP_SERVERS",
          "KAFKA_TOPIC",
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
        new Kafka(
            env.get("KAFKA_BOOTSTRAP_SERVERS"),
            env.get("KAFKA_TOPIC"),
            env.get("KAFKA_GROUP_ID"),
            env.get("KAFKA_USER"),
            env.get("KAFKA_PASSWORD")),
        new Registry(
            env.get("SCHEMA_REGISTRY_URL"),
            env.get("SCHEMA_REGISTRY_USER"),
            env.get("SCHEMA_REGISTRY_PASSWORD")),
        new Catalog(
            env.get("CATALOG_URI"),
            env.get("CATALOG_WAREHOUSE"),
            env.get("CATALOG_CLIENT_ID"),
            env.get("CATALOG_CLIENT_SECRET")),
        new ObjectStorage(
            env.get("S3_ENDPOINT"),
            env.get("S3_ACCESS_KEY"),
            env.get("S3_SECRET_KEY"),
            env.getOrDefault("S3_REGION", "us-east-1")),
        Duration.ofSeconds(Long.parseLong(env.getOrDefault("CHECKPOINT_INTERVAL_SECONDS", "10"))));
  }

  /** Iceberg REST 카탈로그와 S3 호환 스토리지에 붙는 속성. */
  Map<String, String> catalogProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put("uri", catalog.uri());
    properties.put("warehouse", catalog.warehouse());
    properties.put("credential", catalog.clientId() + ":" + catalog.clientSecret());
    properties.put("oauth2-server-uri", catalog.uri() + "/v1/oauth/tokens");
    properties.put("scope", "PRINCIPAL_ROLE:ALL");
    properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    properties.put("s3.endpoint", storage.endpoint());
    // S3 호환 스토리지는 버킷 이름을 호스트가 아니라 경로에 둔다.
    properties.put("s3.path-style-access", "true");
    properties.put("s3.access-key-id", storage.accessKey());
    properties.put("s3.secret-access-key", storage.secretKey());
    properties.put("client.region", storage.region());
    return Map.copyOf(properties);
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}
