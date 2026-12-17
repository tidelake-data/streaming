package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.connectors.ContractColumns;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.serialization.ContractFixtures;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

/**
 * silver 잡이 쌓는 테이블의 모양(계약의 필드 + Kafka 파티션, 오프셋, 도착 시각)과 그 행을 테스트 입력으로 만든다.
 *
 * <p>잡끼리는 서로 참조하지 않으므로 silver 잡의 코드를 쓰지 않고, 같이 쓰는 컬럼 규칙({@link ContractColumns})으로 만든다. silver의 컬럼이
 * 바뀌면 이 픽스처도 같이 본다.
 */
public final class SilverTableFixture {
  private static final AtomicLong OFFSET = new AtomicLong();

  private SilverTableFixture() {}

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

  /** 그 이벤트가 silver에 쌓인 행. */
  public static RowData row(BehaviorEvent event) {
    List<org.apache.avro.Schema.Field> fields = ContractFixtures.schema().getFields();
    GenericRowData row = new GenericRowData(fields.size() + 3);
    for (org.apache.avro.Schema.Field field : fields) {
      row.setField(field.pos(), value(field.name(), event));
    }
    row.setField(fields.size(), 0);
    row.setField(fields.size() + 1, OFFSET.getAndIncrement());
    row.setField(fields.size() + 2, TimestampData.fromEpochMillis(event.arrivedAtMs()));
    return row;
  }

  private static Object value(String field, BehaviorEvent event) {
    return switch (field) {
      case "event_id" -> StringData.fromString(event.eventId());
      case "event_type" -> StringData.fromString(event.eventType());
      case "occurred_at" -> TimestampData.fromEpochMillis(event.occurredAtMs());
      case "user_id" -> StringData.fromString("user-1");
      case "session_id" -> StringData.fromString(event.sessionId());
      case "product_id" ->
          event.productId() == null ? null : StringData.fromString(event.productId());
      case "quantity" -> event.quantity();
      case "platform" -> StringData.fromString(event.platform());
      default -> throw new IllegalArgumentException("no test value for contract field: " + field);
    };
  }
}
