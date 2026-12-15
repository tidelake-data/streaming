package io.tidelake.streaming.connectors;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.kafka.clients.producer.ProducerRecord;

/** 격리 토픽(DLQ)으로 보내는 Kafka sink. 값은 이미 전송 형식으로 직렬화된 격리 레코드다. */
public final class DlqSink {
  private DlqSink() {}

  /**
   * 적어도 한 번 전달한다. 재시작하면 같은 격리 레코드가 다시 나갈 수 있고, 읽는 쪽이 원본 위치와 잡 이름으로 구분한다. 트랜잭션은 쓰지 않는다: 격리는 드물고,
   * 트랜잭션은 체크포인트 간격만큼 지연과 운영 부담을 더한다.
   */
  public static KafkaSink<byte[]> create(KafkaSettings kafka, String topic) {
    return KafkaSink.<byte[]>builder()
        .setBootstrapServers(kafka.bootstrapServers())
        .setKafkaProducerConfig(kafka.clientProperties())
        .setRecordSerializer(serializer(topic))
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();
  }

  /** 격리 토픽은 순서가 필요 없어 키 없이 보낸다(계약의 topics.toml). */
  static KafkaRecordSerializationSchema<byte[]> serializer(String topic) {
    return (value, context, timestamp) -> new ProducerRecord<>(topic, null, value);
  }
}
