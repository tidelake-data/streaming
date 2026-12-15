package io.tidelake.streaming.bronzebehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RawMessageDeserializerTest {
  private static final Instant RECORDED = Instant.parse("2026-12-15T00:00:01.500Z");

  private static RowData deserialize(byte[] key, byte[] value) {
    ConsumerRecord<byte[], byte[]> message =
        new ConsumerRecord<>(
            "commerce.behavior.v1",
            3,
            42L,
            RECORDED.toEpochMilli(),
            TimestampType.LOG_APPEND_TIME,
            0,
            0,
            key,
            value,
            new RecordHeaders(),
            Optional.empty());
    List<RowData> out = new ArrayList<>();
    new RawMessageDeserializer()
        .deserialize(
            message,
            new Collector<>() {
              @Override
              public void collect(RowData row) {
                out.add(row);
              }

              @Override
              public void close() {
                // 닫을 자원이 없다.
              }
            });
    assertThat(out).hasSize(1);
    return out.get(0);
  }

  @Test
  @DisplayName("[BRONZE-R2] 메시지의 키, 값, 파티션, 오프셋, 기록 시각을 바꾸지 않고 넘긴다")
  void passesBytesAndPositionThrough() {
    byte[] key = "user-000001".getBytes(StandardCharsets.UTF_8);
    byte[] value = {0, 0, 0, 0, 1, 9};

    RowData row = deserialize(key, value);

    assertThat(RawMessage.key(row)).isEqualTo(key);
    assertThat(RawMessage.value(row)).isEqualTo(value);
    assertThat(RawMessage.partition(row)).isEqualTo(3);
    assertThat(RawMessage.offset(row)).isEqualTo(42L);
    assertThat(RawMessage.timestamp(row)).isEqualTo(RECORDED);
  }

  @Test
  @DisplayName("[BRONZE-R6] 키나 값이 없는 메시지도 그대로 넘긴다(판정은 해독 단계가 한다)")
  void passesMissingKeyAndValueThrough() {
    RowData row = deserialize(null, null);

    assertThat(RawMessage.key(row)).isNull();
    assertThat(RawMessage.value(row)).isNull();
  }

  @Test
  void producesTheRawRowType() {
    assertThat(new RawMessageDeserializer().getProducedType())
        .isEqualTo(InternalTypeInfo.of(RawMessage.ROW_TYPE));
  }
}
