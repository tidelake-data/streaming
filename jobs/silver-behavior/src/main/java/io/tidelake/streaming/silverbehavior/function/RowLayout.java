package io.tidelake.streaming.silverbehavior.function;

import io.tidelake.streaming.connectors.ContractColumns;
import io.tidelake.streaming.serialization.SourcePosition;
import io.tidelake.streaming.silverbehavior.model.BehaviorFacts;
import io.tidelake.streaming.silverbehavior.rule.SilverSchema;
import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;

/**
 * bronze 행과 silver 행의 컬럼 자리. 컬럼을 이름으로 찾아 두고 행마다 자리로 읽는다.
 *
 * <p>값을 바꾸지 않는다. 판정에 쓸 값을 꺼내고, silver의 컬럼을 이름으로 찾아 옮기는 일만 한다.
 */
public final class RowLayout implements Serializable {
  private static final long serialVersionUID = 1L;

  private final RowData.FieldGetter[] bronze;
  // silver의 각 컬럼이 bronze의 몇 번째 컬럼에서 오는지.
  private final int[] silverFromBronze;
  private final int eventType;
  private final int productId;
  private final int quantity;
  private final int occurredAt;
  private final int partition;
  private final int offset;
  private final int arrivedAt;
  private final int silverEventId;
  private final RowData.FieldGetter silverOccurredAt;

  private RowLayout(RowType bronzeType, RowType silverType) {
    List<String> names = bronzeType.getFieldNames();
    bronze = new RowData.FieldGetter[names.size()];
    for (int i = 0; i < bronze.length; i++) {
      bronze[i] = RowData.createFieldGetter(bronzeType.getTypeAt(i), i);
    }
    silverFromBronze =
        silverType.getFieldNames().stream().mapToInt(name -> index(bronzeType, name)).toArray();
    eventType = index(bronzeType, "event_type");
    productId = index(bronzeType, "product_id");
    quantity = index(bronzeType, "quantity");
    occurredAt = index(bronzeType, SilverSchema.OCCURRED_AT);
    partition = index(bronzeType, ContractColumns.KAFKA_PARTITION);
    offset = index(bronzeType, ContractColumns.KAFKA_OFFSET);
    arrivedAt = index(bronzeType, ContractColumns.KAFKA_TIMESTAMP);
    silverEventId = index(silverType, SilverSchema.EVENT_ID);
    int silverOccurred = index(silverType, SilverSchema.OCCURRED_AT);
    silverOccurredAt =
        RowData.createFieldGetter(silverType.getTypeAt(silverOccurred), silverOccurred);
  }

  public static RowLayout of(RowType bronzeType, RowType silverType) {
    return new RowLayout(bronzeType, silverType);
  }

  private static int index(RowType type, String name) {
    int index = type.getFieldIndex(name);
    if (index < 0) {
      throw new IllegalArgumentException("column not found: " + name + " in " + type);
    }
    return index;
  }

  /** bronze 행에서 규칙 판정에 쓸 값을 꺼낸다. */
  BehaviorFacts facts(RowData bronzeRow) {
    Object product = bronze[productId].getFieldOrNull(bronzeRow);
    return new BehaviorFacts(
        String.valueOf(bronze[eventType].getFieldOrNull(bronzeRow)),
        product == null ? null : product.toString(),
        (Integer) bronze[quantity].getFieldOrNull(bronzeRow),
        instant(bronze[occurredAt].getFieldOrNull(bronzeRow)),
        instant(bronze[arrivedAt].getFieldOrNull(bronzeRow)));
  }

  /** bronze 행이 온 Kafka 위치. 격리 레코드가 원본을 가리킬 때 쓴다. */
  SourcePosition source(RowData bronzeRow, String topic) {
    return new SourcePosition(
        topic,
        (Integer) bronze[partition].getFieldOrNull(bronzeRow),
        (Long) bronze[offset].getFieldOrNull(bronzeRow),
        instant(bronze[arrivedAt].getFieldOrNull(bronzeRow)));
  }

  /** bronze 행에서 silver의 컬럼만 같은 값으로 옮긴다. */
  RowData toSilver(RowData bronzeRow) {
    GenericRowData row = new GenericRowData(silverFromBronze.length);
    for (int i = 0; i < silverFromBronze.length; i++) {
      row.setField(i, bronze[silverFromBronze[i]].getFieldOrNull(bronzeRow));
    }
    return row;
  }

  String eventId(RowData silverRow) {
    return silverRow.getString(silverEventId).toString();
  }

  Instant occurredAt(RowData silverRow) {
    return instant(silverOccurredAt.getFieldOrNull(silverRow));
  }

  private static Instant instant(Object timestamp) {
    return ((TimestampData) timestamp).toInstant();
  }
}
