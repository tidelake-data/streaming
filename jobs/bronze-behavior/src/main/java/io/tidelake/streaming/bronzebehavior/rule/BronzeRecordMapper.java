package io.tidelake.streaming.bronzebehavior.rule;

import io.tidelake.streaming.bronzebehavior.model.KafkaPosition;
import io.tidelake.streaming.serialization.ContractFields;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

/** 이벤트 한 건을 bronze 테이블의 컬럼 순서대로 값의 목록으로 옮긴다. 값은 바꾸지 않는다. */
public final class BronzeRecordMapper {
  private BronzeRecordMapper() {}

  /**
   * 계약의 필드 순서대로 값을 꺼내고 Kafka 위치를 끝에 붙인다(BRONZE-R1, R2). 순서는 {@link BronzeSchema#tableSchema}의 컬럼과
   * 같다. null인 필드는 null로 둔다.
   */
  public static List<Object> toValues(GenericRecord event, KafkaPosition position) {
    List<Object> values = new ArrayList<>();
    for (Schema.Field field : event.getSchema().getFields()) {
      values.add(plainValue(ContractFields.valueSchema(field.schema()), event.get(field.pos())));
    }
    values.add(position.partition());
    values.add(position.offset());
    values.add(position.timestamp());
    return Collections.unmodifiableList(values);
  }

  private static Object plainValue(Schema schema, Object value) {
    if (value == null) {
      return null;
    }
    return switch (schema.getType()) {
      // Avro는 문자열을 Utf8로, enum을 기호 객체로 준다. 글자는 그대로 두고 형식만 맞춘다.
      case STRING, ENUM -> value.toString();
      case LONG ->
          schema.getLogicalType() instanceof LogicalTypes.TimestampMillis
              ? Instant.ofEpochMilli((Long) value)
              : value;
      default -> value;
    };
  }
}
