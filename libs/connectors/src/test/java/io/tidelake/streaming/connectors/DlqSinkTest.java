package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DlqSinkTest {
  @Test
  @DisplayName("[INGEST-R12] 격리 레코드는 격리 토픽에 키 없이, 값은 받은 바이트 그대로 나간다")
  void sendsValueUnchangedWithoutKey() {
    byte[] value = {0, 0, 0, 0, 2, 42};

    ProducerRecord<byte[], byte[]> record =
        DlqSink.serializer("commerce.behavior.dlq.v1").serialize(value, null, 1L);

    assertThat(record.topic()).isEqualTo("commerce.behavior.dlq.v1");
    assertThat(record.key()).isNull();
    assertThat(record.value()).isEqualTo(value);
  }

  @Test
  void sinkIsBuiltWithoutConnecting() {
    assertThat(
            DlqSink.create(
                new KafkaSettings("kafka:9093", "streaming", "secret"), "commerce.behavior.dlq.v1"))
        .isNotNull();
  }
}
