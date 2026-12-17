package io.tidelake.streaming.silverbehavior.rule;

import io.tidelake.streaming.connectors.ContractColumns;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/** 계약의 Avro 스키마에서 silver 테이블의 형식을 만든다. 컬럼을 손으로 나열하지 않는다. */
public final class SilverSchema {
  public static final String EVENT_ID = "event_id";
  public static final String OCCURRED_AT = "occurred_at";

  private SilverSchema() {}

  /**
   * 계약의 필드 전부와, bronze의 원본 행을 찾아갈 Kafka 파티션·오프셋(SILVER-R1), 도착 시각(SILVER-R9).
   *
   * <p>도착 시각은 silver를 이어 읽는 잡이 워터마크를 만드는 컬럼이다. 발생 시각은 클라이언트가 보낸 값이라 워터마크에 쓰지 않는다.
   */
  public static Schema tableSchema(org.apache.avro.Schema contract) {
    List<Types.NestedField> columns = new ArrayList<>(ContractColumns.of(contract));
    int next = columns.size() + 1;
    columns.add(
        Types.NestedField.required(next, ContractColumns.KAFKA_PARTITION, Types.IntegerType.get()));
    columns.add(
        Types.NestedField.required(next + 1, ContractColumns.KAFKA_OFFSET, Types.LongType.get()));
    columns.add(
        Types.NestedField.required(
            next + 2, ContractColumns.KAFKA_TIMESTAMP, Types.TimestampType.withZone()));
    return new Schema(columns);
  }

  /** 발생 시각의 날짜(UTC)로 나눈다. bronze와 같은 단위라 재처리와 보존을 날짜로 맞출 수 있다. */
  public static PartitionSpec partitionSpec(Schema table) {
    return PartitionSpec.builderFor(table).day(OCCURRED_AT).build();
  }
}
