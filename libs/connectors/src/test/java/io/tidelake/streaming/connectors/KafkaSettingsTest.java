package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class KafkaSettingsTest {
  @Test
  void clientUsesTlsAndScram() {
    var properties =
        new KafkaSettings("kafka:9093", "streaming", "kafka-secret").clientProperties();

    assertThat(properties.getProperty("security.protocol")).isEqualTo("SASL_SSL");
    assertThat(properties.getProperty("sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
    assertThat(properties.getProperty("sasl.jaas.config"))
        .contains("username=\"streaming\"")
        .contains("password=\"kafka-secret\"");
  }
}
