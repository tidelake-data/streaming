package io.tidelake.streaming.serialization;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class QuarantineRecordsTest {
  private static final SourcePosition SOURCE =
      new SourcePosition(
          "commerce.behavior.v1", 2, 10_482L, Instant.parse("2026-12-15T00:00:01.500Z"));

  @Test
  @DisplayName("[INGEST-R12] 격리 레코드는 원본의 토픽·파티션·오프셋·기록 시각, 사유, 잡 이름을 가진다")
  void carriesOriginReasonAndJob() {
    GenericRecord record =
        QuarantineRecords.of(SOURCE, "MISSING_PRODUCT", "no product", "silver-behavior");

    assertThat(record.getSchema()).isEqualTo(ContractSchemas.quarantinedRecord());
    assertThat(record.get("source_topic")).isEqualTo("commerce.behavior.v1");
    assertThat(record.get("source_partition")).isEqualTo(2);
    assertThat(record.get("source_offset")).isEqualTo(10_482L);
    assertThat(record.get("source_timestamp")).isEqualTo(1_797_292_801_500L);
    assertThat(record.get("reason")).isEqualTo("MISSING_PRODUCT");
    assertThat(record.get("detail")).isEqualTo("no product");
    assertThat(record.get("job")).isEqualTo("silver-behavior");
    assertThat(record.get("source_key")).isNull();
    assertThat(record.get("source_value")).isNull();
    assertThat(GenericData.get().validate(record.getSchema(), record)).isTrue();
  }

  @Test
  @DisplayName("[INGEST-R12] 읽을 수 없는 메시지의 격리 레코드는 원본 키와 값의 바이트를 가진다")
  void carriesOriginalBytesWhenUndecodable() {
    byte[] key = "user-000001".getBytes(StandardCharsets.UTF_8);
    byte[] value = {0, 1, 2, (byte) 0xff};

    GenericRecord record =
        QuarantineRecords.withOriginal(SOURCE, key, value, "UNDECODABLE", "bad", "bronze-behavior");

    assertThat(record.get("source_key")).isEqualTo(ByteBuffer.wrap(key));
    assertThat(record.get("source_value")).isEqualTo(ByteBuffer.wrap(value));
    assertThat(GenericData.get().validate(record.getSchema(), record)).isTrue();
  }

  @Test
  @DisplayName("[INGEST-R12] 키가 없는 메시지의 격리 레코드는 키를 비워 둔다")
  void leavesMissingKeyEmpty() {
    GenericRecord record =
        QuarantineRecords.withOriginal(SOURCE, null, new byte[] {1}, "UNDECODABLE", "bad", "j");

    assertThat(record.get("source_key")).isNull();
    assertThat(record.get("source_value")).isEqualTo(ByteBuffer.wrap(new byte[] {1}));
  }

  @Test
  @DisplayName("[INGEST-R12] 격리 레코드는 레지스트리 전송 형식으로 쓰고 같은 값으로 읽힌다")
  void survivesTheWireFormat() throws IOException {
    GenericRecord record =
        QuarantineRecords.withOriginal(
            SOURCE, new byte[] {7}, new byte[] {8, 9}, "UNDECODABLE", "bad", "bronze-behavior");

    Decoded decoded =
        ConfluentWire.decode(
            ConfluentWire.encode(InMemorySchemas.QUARANTINE_ID, record),
            ContractSchemas.quarantinedRecord(),
            new InMemorySchemas());

    assertThat(decoded).isInstanceOf(Decoded.Event.class);
    GenericRecord read = ((Decoded.Event) decoded).value();
    assertThat(read.get("reason").toString()).isEqualTo("UNDECODABLE");
    assertThat(read.get("source_value")).isEqualTo(ByteBuffer.wrap(new byte[] {8, 9}));
    assertThat(read.get("source_offset")).isEqualTo(10_482L);
  }
}
