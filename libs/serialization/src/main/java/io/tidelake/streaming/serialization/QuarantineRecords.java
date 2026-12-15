package io.tidelake.streaming.serialization;

import java.nio.ByteBuffer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** 격리 토픽에 실을 레코드를 만든다(INGEST-R12). */
public final class QuarantineRecords {
  private QuarantineRecords() {}

  /** 원본이 bronze에 남아 있는 격리. 위치만 싣는다. */
  public static GenericRecord of(SourcePosition source, String reason, String detail, String job) {
    GenericRecord record = new GenericData.Record(schema());
    record.put("source_topic", source.topic());
    record.put("source_partition", source.partition());
    record.put("source_offset", source.offset());
    record.put("source_timestamp", source.timestamp().toEpochMilli());
    record.put("reason", reason);
    record.put("detail", detail);
    record.put("job", job);
    return record;
  }

  /** 읽을 수 없어 어디에도 남지 않는 메시지의 격리. 원본 키와 값을 그대로 싣는다. */
  public static GenericRecord withOriginal(
      SourcePosition source, byte[] key, byte[] value, String reason, String detail, String job) {
    GenericRecord record = of(source, reason, detail, job);
    record.put("source_key", key == null ? null : ByteBuffer.wrap(key));
    record.put("source_value", value == null ? null : ByteBuffer.wrap(value));
    return record;
  }

  private static Schema schema() {
    return SchemaHolder.QUARANTINED;
  }

  // 스키마 해석은 한 번만 한다. 건마다 리소스를 읽지 않는다.
  private static final class SchemaHolder {
    static final Schema QUARANTINED = ContractSchemas.quarantinedRecord();
  }
}
