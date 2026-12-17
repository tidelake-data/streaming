package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.connectors.ContractColumns;
import io.tidelake.streaming.serialization.ContractTables;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/** 계약의 테이블 정의에서 gold 테이블의 형식을 만든다. 컬럼과 키를 손으로 나열하지 않는다(GOLD-R13). */
public final class GoldSchema {
  public static final String BEHAVIOR_COUNTS = "gold.behavior_counts_1m";
  public static final String PRODUCT_ACTIVITY = "gold.product_activity_1m";
  public static final String SESSION_FUNNEL = "gold.session_funnel";
  public static final String WINDOW_START = "window_start";

  /** 그 키에 반영된 이벤트 수. ClickHouse 사본이 이 값이 큰 행을 최신으로 본다. */
  public static final String EVENT_COUNT = "event_count";

  private GoldSchema() {}

  /** 계약의 필드 전부. 계약의 키가 식별자 필드가 되어 같은 키의 행을 고쳐 쓸 수 있다(GOLD-R6). */
  public static Schema tableSchema(ContractTables.Table table) {
    List<Types.NestedField> columns = ContractColumns.of(table.schema());
    Set<Integer> identifiers = new HashSet<>();
    for (String key : table.key()) {
      identifiers.add(
          columns.stream()
              .filter(column -> column.name().equals(key))
              .findFirst()
              .orElseThrow(() ->
                  new IllegalArgumentException(
                      "key is not a column of " + table.name() + ": " + key))
              .fieldId());
    }
    return new Schema(columns, identifiers);
  }

  /** 구간 테이블은 구간의 날짜(UTC)로 나눈다. 세션 테이블은 나누지 않는다. */
  public static PartitionSpec partitionSpec(Schema table) {
    return table.findField(WINDOW_START) == null
        ? PartitionSpec.unpartitioned()
        : PartitionSpec.builderFor(table).day(WINDOW_START).build();
  }
}
