package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.serialization.ContractTables;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ClickHouseRowMapperTest {
  private static final ContractTables.Table SESSIONS = ContractTables.table("gold.session_funnel");
  private static final LogicalType TIME = new LocalZonedTimestampType(6);
  private static final RowType ROW_TYPE =
      RowType.of(
          new LogicalType[] {
            VarCharType.STRING_TYPE, new BigIntType(), TIME, TIME, TIME, TIME, TIME
          },
          new String[] {
            "session_id",
            "event_count",
            "first_event_at",
            "last_event_at",
            "first_view_at",
            "first_click_at",
            "first_add_to_cart_at"
          });

  private static RowData viewOnly() {
    return GenericRowData.of(
        StringData.fromString("s1"),
        2L,
        TimestampData.fromEpochMillis(1_000L),
        TimestampData.fromEpochMillis(5_000L),
        TimestampData.fromEpochMillis(1_000L),
        null,
        null);
  }

  @Test
  @DisplayName("[GOLD-R13] 커넥터에 알리는 컬럼의 이름, 순서, 타입은 ClickHouse 테이블을 만드는 문장과 같다")
  void bindingsMatchTheTableDefinition() {
    ClickHouseRowMapper mapper = ClickHouseRowMapper.of(SESSIONS, ROW_TYPE);

    String statement = ClickHouseTables.createTable(SESSIONS, "event_count");
    assertThat(mapper.bindings()).hasSize(7);
    assertThat(mapper.bindings())
        .allSatisfy(binding -> {
          assertThat(binding.mapKey).isEqualTo(binding.columnName);
          assertThat(statement)
              .contains("`" + binding.columnName + "` " + binding.column.getOriginalTypeName());
        });
    assertThat(mapper.bindings().stream().map(binding -> binding.columnName))
        .containsExactlyElementsOf(ROW_TYPE.getFieldNames());
    assertThat(mapper.bindings().get(5).column.getOriginalTypeName())
        .isEqualTo("Nullable(DateTime64(3, 'UTC'))");
  }

  @Test
  @DisplayName("[GOLD-R13] 행의 값은 컬럼 이름으로 놓이고, 시각은 UTC 시각으로, 없는 값은 null로 간다")
  void mapsValuesByColumnName() {
    Map<String, Object> out = new HashMap<>();

    ClickHouseRowMapper.of(SESSIONS, ROW_TYPE).toMap(viewOnly(), out);

    assertThat(out)
        .containsOnlyKeys(ROW_TYPE.getFieldNames())
        .containsEntry("session_id", "s1")
        .containsEntry("event_count", 2L)
        .containsEntry("first_event_at", Instant.ofEpochMilli(1_000L).atZone(ZoneOffset.UTC))
        .containsEntry("last_event_at", Instant.ofEpochMilli(5_000L).atZone(ZoneOffset.UTC))
        .containsEntry("first_view_at", Instant.ofEpochMilli(1_000L).atZone(ZoneOffset.UTC))
        .containsEntry("first_click_at", null)
        .containsEntry("first_add_to_cart_at", null);
  }

  @Test
  @DisplayName("[GOLD-R13] 작업 노드로 직렬화돼 넘어간 뒤에도 같은 값을 낸다")
  void survivesJavaSerialization() throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(ClickHouseRowMapper.of(SESSIONS, ROW_TYPE));
    }
    ClickHouseRowMapper restored;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      restored = (ClickHouseRowMapper) in.readObject();
    }
    Map<String, Object> out = new HashMap<>();

    restored.toMap(viewOnly(), out);

    assertThat(out).containsEntry("session_id", "s1").containsEntry("event_count", 2L);
    assertThat(restored.bindings()).hasSize(7);
  }

  @Test
  @DisplayName("[GOLD-R13] 행의 컬럼이 계약의 필드와 이름이나 순서가 다르면 실패한다")
  void rejectsARowTypeThatDiffersFromTheContract() {
    RowType reordered =
        RowType.of(
            new LogicalType[] {
              new BigIntType(), VarCharType.STRING_TYPE, TIME, TIME, TIME, TIME, TIME
            },
            new String[] {
              "event_count",
              "session_id",
              "first_event_at",
              "last_event_at",
              "first_view_at",
              "first_click_at",
              "first_add_to_cart_at"
            });

    assertThatThrownBy(() -> ClickHouseRowMapper.of(SESSIONS, reordered))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("session_id");
    assertThat(List.of(ROW_TYPE.getFieldNames())).isNotEmpty();
  }
}
