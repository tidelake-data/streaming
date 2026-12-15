package io.tidelake.streaming.connectors;

import java.util.Properties;

/** Kafka 접속 정보. TLS와 SCRAM으로 붙는다. 브로커의 CA는 JVM의 신뢰 저장소에 있어야 한다. */
public record KafkaSettings(String bootstrapServers, String user, String password) {
  public Properties clientProperties() {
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
