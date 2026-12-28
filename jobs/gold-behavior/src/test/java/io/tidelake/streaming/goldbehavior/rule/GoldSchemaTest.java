package io.tidelake.streaming.goldbehavior.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.connectors.ClickHouseTables;
import io.tidelake.streaming.serialization.ContractTables;
import java.util.List;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class GoldSchemaTest {
  private static Schema schemaOf(String table) {
    return GoldSchema.tableSchema(ContractTables.table(table));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        GoldSchema.BEHAVIOR_COUNTS,
        GoldSchema.PRODUCT_ACTIVITY,
        GoldSchema.SESSION_FUNNEL,
        GoldSchema.CATEGORY_ACTIVITY
      })
  @DisplayName("[GOLD-R13] [ENRICH-R1] 네 테이블의 컬럼은 계약의 필드와 이름, 순서가 같고 식별자 필드는 계약의 키다")
  void columnsAndIdentifiersFollowTheContract(String name) {
    ContractTables.Table contract = ContractTables.table(name);

    Schema table = GoldSchema.tableSchema(contract);

    assertThat(table.columns().stream().map(Types.NestedField::name))
        .containsExactlyElementsOf(
            contract.schema().getFields().stream().map(field -> field.name()).toList());
    assertThat(table.identifierFieldNames()).containsExactlyInAnyOrderElementsOf(contract.key());
  }

  @Test
  @DisplayName("[GOLD-R13] 구간의 시작은 시간대 있는 시각, 건수와 수량은 64비트 정수, 종류와 플랫폼은 문자열이다")
  void mapsTypes() {
    Schema counts = schemaOf(GoldSchema.BEHAVIOR_COUNTS);
    Schema products = schemaOf(GoldSchema.PRODUCT_ACTIVITY);

    assertThat(counts.findType("window_start")).isEqualTo(Types.TimestampType.withZone());
    assertThat(counts.findType("event_type")).isEqualTo(Types.StringType.get());
    assertThat(counts.findType("platform")).isEqualTo(Types.StringType.get());
    assertThat(counts.findType("event_count")).isEqualTo(Types.LongType.get());
    assertThat(products.findType("add_quantity")).isEqualTo(Types.LongType.get());
    assertThat(products.findField("product_id").isRequired()).isTrue();
  }

  @Test
  @DisplayName("[ENRICH-R1] [ENRICHOPS-R1] 카테고리 테이블의 ClickHouse 컬럼은 계약과 같고 버전 컬럼은 계약의 emitted_at이다")
  void categoryTableOnClickHouseFollowsTheContract() {
    ContractTables.Table contract = ContractTables.table(GoldSchema.CATEGORY_ACTIVITY);

    String statement = ClickHouseTables.createTable(contract, contract.version());

    assertThat(statement)
        .contains("ENGINE = ReplacingMergeTree(`emitted_at`)")
        .contains("ORDER BY (`window_start`, `category`)")
        .contains(
            "(`window_start` DateTime64(3, 'UTC'), `category` String, `view_count` Int64,"
                + " `click_count` Int64, `add_to_cart_count` Int64, `add_amount` Int64,"
                + " `event_count` Int64, `order_count` Int64, `order_amount` Int64,"
                + " `emitted_at` DateTime64(3, 'UTC'))");
    assertThat(GoldSchema.partitionSpec(schemaOf(GoldSchema.CATEGORY_ACTIVITY)).fields())
        .singleElement()
        .satisfies(field -> assertThat(field.transform().toString()).isEqualTo("day"));
  }

  @Test
  @DisplayName("[GOLD-R13] 세션의 단계별 첫 시각은 없을 수 있고 나머지는 필수다")
  void stepTimesAreOptional() {
    Schema sessions = schemaOf(GoldSchema.SESSION_FUNNEL);

    assertThat(sessions.findField("session_id").isRequired()).isTrue();
    assertThat(sessions.findField("first_event_at").isRequired()).isTrue();
    assertThat(sessions.findField("first_view_at").isOptional()).isTrue();
    assertThat(sessions.findField("first_click_at").isOptional()).isTrue();
    assertThat(sessions.findField("first_add_to_cart_at").isOptional()).isTrue();
  }

  @Test
  @DisplayName("[GOLD-R13] 구간 테이블은 키에 든 window_start의 날짜로 나누고 세션 테이블은 나누지 않는다")
  void windowTablesArePartitionedByDay() {
    Schema counts = schemaOf(GoldSchema.BEHAVIOR_COUNTS);
    Schema products = schemaOf(GoldSchema.PRODUCT_ACTIVITY);

    for (Schema table : List.of(counts, products)) {
      PartitionSpec spec = GoldSchema.partitionSpec(table);
      assertThat(spec.fields()).hasSize(1);
      assertThat(spec.fields().get(0).transform().toString()).isEqualTo("day");
      assertThat(spec.fields().get(0).sourceId())
          .isEqualTo(table.findField("window_start").fieldId());
      // 고쳐 쓰려면 파티션의 원본 컬럼이 키에 들어 있어야 한다.
      assertThat(table.identifierFieldNames()).contains("window_start");
    }
    assertThat(GoldSchema.partitionSpec(schemaOf(GoldSchema.SESSION_FUNNEL)).isUnpartitioned())
        .isTrue();
  }

  @Test
  @DisplayName("[GOLD-R13] 계약의 키가 스키마에 없으면 실패한다")
  void rejectsAKeyThatIsNotAColumn() {
    ContractTables.Table contract = ContractTables.table(GoldSchema.SESSION_FUNNEL);

    assertThatThrownBy(() ->
            GoldSchema.tableSchema(
                new ContractTables.Table(contract.name(), contract.schema(), List.of("missing"))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("missing");
  }
}
