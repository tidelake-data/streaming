package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;

/** silver의 행에서 집계에 쓰는 값만 꺼낸다. 컬럼을 이름으로 찾아 두고 행마다 자리로 읽는다. 값을 바꾸지 않는다. */
public final class SilverRows implements MapFunction<RowData, BehaviorEvent> {
  private static final long serialVersionUID = 1L;

  private final int eventId;
  private final int eventType;
  private final int platform;
  private final int productId;
  private final int quantity;
  private final int sessionId;
  private final int occurredAt;
  private final int occurredAtPrecision;
  private final int arrivedAt;
  private final int arrivedAtPrecision;

  private SilverRows(RowType silverType) {
    eventId = index(silverType, "event_id");
    eventType = index(silverType, "event_type");
    platform = index(silverType, "platform");
    productId = index(silverType, "product_id");
    quantity = index(silverType, "quantity");
    sessionId = index(silverType, "session_id");
    occurredAt = index(silverType, "occurred_at");
    occurredAtPrecision = LogicalTypeChecks.getPrecision(silverType.getTypeAt(occurredAt));
    // 도착 시각(SILVER-R9). 상태를 지우는 때를 정하는 데 쓴다.
    arrivedAt = index(silverType, "kafka_timestamp");
    arrivedAtPrecision = LogicalTypeChecks.getPrecision(silverType.getTypeAt(arrivedAt));
  }

  public static SilverRows of(RowType silverType) {
    return new SilverRows(silverType);
  }

  private static int index(RowType type, String name) {
    int index = type.getFieldIndex(name);
    if (index < 0) {
      throw new IllegalArgumentException("column not found: " + name + " in " + type);
    }
    return index;
  }

  @Override
  public BehaviorEvent map(RowData row) {
    return new BehaviorEvent(
        row.getString(eventId).toString(),
        row.getString(eventType).toString(),
        row.getString(platform).toString(),
        row.isNullAt(productId) ? null : row.getString(productId).toString(),
        row.isNullAt(quantity) ? null : Integer.valueOf(row.getInt(quantity)),
        row.getString(sessionId).toString(),
        row.getTimestamp(occurredAt, occurredAtPrecision).getMillisecond(),
        row.getTimestamp(arrivedAt, arrivedAtPrecision).getMillisecond());
  }
}
