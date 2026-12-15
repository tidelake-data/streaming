package io.tidelake.streaming.bronzebehavior.rule;

import io.tidelake.streaming.connectors.ContractColumns;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/** 계약의 Avro 스키마에서 bronze 테이블의 형식을 만든다. 컬럼을 손으로 나열하지 않는다. */
public final class BronzeSchema {
  public static final String KAFKA_PARTITION = ContractColumns.KAFKA_PARTITION;
  public static final String KAFKA_OFFSET = ContractColumns.KAFKA_OFFSET;
  public static final String KAFKA_TIMESTAMP = ContractColumns.KAFKA_TIMESTAMP;
  public static final String PARTITION_SOURCE = "occurred_at";

  private BronzeSchema() {}

  /** 계약의 필드를 순서대로 옮기고, 원본을 되짚을 Kafka 위치 컬럼을 끝에 붙인다(BRONZE-R2). */
  public static Schema tableSchema(org.apache.avro.Schema contract) {
    List<Types.NestedField> columns = new ArrayList<>(ContractColumns.of(contract));
    int next = columns.size() + 1;
    columns.add(Types.NestedField.required(next, KAFKA_PARTITION, Types.IntegerType.get()));
    columns.add(Types.NestedField.required(next + 1, KAFKA_OFFSET, Types.LongType.get()));
    columns.add(
        Types.NestedField.required(next + 2, KAFKA_TIMESTAMP, Types.TimestampType.withZone()));
    return new Schema(columns);
  }

  /** 발생 시각의 날짜(UTC)로 나눈다(BRONZE-R3). 재처리와 보존이 날짜 단위로 이뤄지기 때문이다. */
  public static PartitionSpec partitionSpec(Schema table) {
    return PartitionSpec.builderFor(table).day(PARTITION_SOURCE).build();
  }
}
