package io.tidelake.streaming.connectors;

import io.tidelake.streaming.serialization.ContractFields;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** 계약의 Avro 스키마에서 Iceberg 테이블의 컬럼을 만든다. 컬럼을 손으로 나열하지 않는다. */
public final class ContractColumns {
  /** 원본을 되짚을 Kafka 위치 컬럼의 이름. bronze가 붙이고 silver가 읽는다. */
  public static final String KAFKA_PARTITION = "kafka_partition";

  public static final String KAFKA_OFFSET = "kafka_offset";
  public static final String KAFKA_TIMESTAMP = "kafka_timestamp";

  private ContractColumns() {}

  /** 계약의 필드를 순서대로 옮긴다. 컬럼 번호는 1부터 차례로 붙는다. */
  public static List<Types.NestedField> of(Schema contract) {
    List<Types.NestedField> columns = new ArrayList<>();
    for (Schema.Field field : contract.getFields()) {
      int id = columns.size() + 1;
      Type type = columnType(field.name(), ContractFields.valueSchema(field.schema()));
      columns.add(
          ContractFields.isNullable(field.schema())
              ? Types.NestedField.optional(id, field.name(), type)
              : Types.NestedField.required(id, field.name(), type));
    }
    return columns;
  }

  private static Type columnType(String name, Schema value) {
    return switch (value.getType()) {
      // uuid 같은 논리 타입이 붙은 문자열과 enum도 보낸 글자 그대로 둔다.
      case STRING, ENUM -> Types.StringType.get();
      case INT -> Types.IntegerType.get();
      case LONG ->
          value.getLogicalType() instanceof LogicalTypes.TimestampMillis
              ? Types.TimestampType.withZone()
              : Types.LongType.get();
      default ->
          throw new IllegalArgumentException(
              "unsupported contract type for field " + name + ": " + value.getType());
    };
  }
}
