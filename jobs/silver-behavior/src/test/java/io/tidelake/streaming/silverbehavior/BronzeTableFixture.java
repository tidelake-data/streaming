package io.tidelake.streaming.silverbehavior;

import io.tidelake.streaming.connectors.ContractColumns;
import io.tidelake.streaming.serialization.ContractFields;
import io.tidelake.streaming.serialization.ContractFixtures;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

/**
 * bronze 잡이 쌓는 테이블의 모양(계약의 필드 + Kafka 파티션, 오프셋, 기록 시각)과 그 행을 테스트 입력으로 만든다.
 *
 * <p>잡끼리는 서로 참조하지 않으므로 bronze 잡의 코드를 쓰지 않고, 같이 쓰는 컬럼 규칙({@link ContractColumns})으로 만든다.
 */
public final class BronzeTableFixture {
  public static final String TOPIC = "commerce.behavior.v1";

  private BronzeTableFixture() {}

  public static Schema schema() {
    List<Types.NestedField> columns =
        new ArrayList<>(ContractColumns.of(ContractFixtures.schema()));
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

  public static RowType rowType() {
    return FlinkSchemaUtil.convert(schema());
  }

  /** 이벤트가 그 파티션·오프셋에, arrivedAt에 도착해 bronze에 쌓인 행. */
  public static RowData row(GenericRecord event, int partition, long offset, Instant arrivedAt) {
    List<org.apache.avro.Schema.Field> fields = event.getSchema().getFields();
    GenericRowData row = new GenericRowData(fields.size() + 3);
    for (org.apache.avro.Schema.Field field : fields) {
      row.setField(
          field.pos(),
          internal(ContractFields.valueSchema(field.schema()), event.get(field.pos())));
    }
    row.setField(fields.size(), partition);
    row.setField(fields.size() + 1, offset);
    row.setField(fields.size() + 2, TimestampData.fromInstant(arrivedAt));
    return row;
  }

  private static Object internal(org.apache.avro.Schema type, Object value) {
    if (value == null) {
      return null;
    }
    return switch (type.getType()) {
      case STRING, ENUM -> StringData.fromString(value.toString());
      case LONG ->
          type.getLogicalType() != null
              ? TimestampData.fromInstant(Instant.ofEpochMilli((Long) value))
              : value;
      default -> value;
    };
  }
}
