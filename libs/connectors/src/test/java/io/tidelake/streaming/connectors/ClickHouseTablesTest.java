package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.serialization.ContractTables;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ClickHouseTablesTest {
  private static final String VERSION = "event_count";

  /** 문장의 괄호 안에서 컬럼 이름만 순서대로 꺼낸다. */
  private static List<String> columnNames(String statement) {
    String columns =
        statement.substring(statement.indexOf(" (") + 2, statement.indexOf(") ENGINE"));
    Matcher matcher = Pattern.compile("(?:^|, )`([a-z0-9_]+)` ").matcher(columns);
    List<String> names = new ArrayList<>();
    while (matcher.find()) {
      names.add(matcher.group(1));
    }
    return names;
  }

  @Test
  @DisplayName("[GOLD-R13] 건수 테이블은 계약의 컬럼, ReplacingMergeTree(event_count), 키 순서의 정렬 키로 만들어진다")
  void createsTheCountsTableFromTheContract() {
    String statement =
        ClickHouseTables.createTable(ContractTables.table("gold.behavior_counts_1m"), VERSION);

    assertThat(statement)
        .isEqualTo(
            "CREATE TABLE IF NOT EXISTS `gold`.`behavior_counts_1m` ("
                + "`window_start` DateTime64(3, 'UTC'), `event_type` String, `platform` String, "
                + "`event_count` Int64) ENGINE = ReplacingMergeTree(`event_count`) "
                + "ORDER BY (`window_start`, `event_type`, `platform`)");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"gold.behavior_counts_1m", "gold.product_activity_1m", "gold.session_funnel"})
  @DisplayName("[GOLD-R13] 세 테이블의 컬럼 이름과 순서는 계약의 필드와 같다")
  void columnsFollowTheContractFields(String name) {
    ContractTables.Table table = ContractTables.table(name);

    String statement = ClickHouseTables.createTable(table, VERSION);

    assertThat(columnNames(statement))
        .containsExactlyElementsOf(
            table.schema().getFields().stream().map(Schema.Field::name).toList());
  }

  @Test
  @DisplayName("[GOLD-R13] 없을 수 있는 시각은 Nullable로, 키는 Nullable이 아닌 컬럼으로 만들어진다")
  void nullableFieldsBecomeNullableColumns() {
    String statement =
        ClickHouseTables.createTable(ContractTables.table("gold.session_funnel"), VERSION);

    assertThat(statement)
        .contains("`session_id` String, `event_count` Int64, ")
        .contains("`first_event_at` DateTime64(3, 'UTC'), ")
        .contains("`first_view_at` Nullable(DateTime64(3, 'UTC')), ")
        .contains("`first_add_to_cart_at` Nullable(DateTime64(3, 'UTC')))")
        .endsWith("ENGINE = ReplacingMergeTree(`event_count`) ORDER BY (`session_id`)");
  }

  @Test
  @DisplayName("[GOLD-R13] 32비트 정수는 Int32로 만들어진다")
  void mapsIntegers() {
    Schema schema =
        SchemaBuilder.record("WithInt").fields().requiredString("id").requiredInt("n").endRecord();

    assertThat(
            ClickHouseTables.createTable(
                new ContractTables.Table("gold.with_int", schema, List.of("id")), "n"))
        .contains("`id` String, `n` Int32)");
  }

  @Test
  @DisplayName("[GOLD-R13] 이름에 식별자로 쓸 수 없는 글자가 있으면 문장을 만들지 않는다")
  void rejectsNamesThatAreNotIdentifiers() {
    Schema schema = ContractTables.table("gold.session_funnel").schema();

    assertThatThrownBy(() ->
            ClickHouseTables.createTable(
                new ContractTables.Table(
                    "gold.x` (a String) ENGINE = Memory --", schema, List.of("session_id")),
                VERSION))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
            ClickHouseTables.createTable(
                new ContractTables.Table("Gold.sessions", schema, List.of("session_id")), VERSION))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("[GOLD-R13] 키나 버전 컬럼이 스키마에 없거나 키가 null일 수 있으면 실패한다")
  void rejectsKeysAndVersionsThatDoNotFitTheSchema() {
    Schema schema = ContractTables.table("gold.session_funnel").schema();

    assertThatThrownBy(() ->
            ClickHouseTables.createTable(
                new ContractTables.Table("gold.sessions", schema, List.of("missing")), VERSION))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("missing");
    assertThatThrownBy(() ->
            ClickHouseTables.createTable(
                new ContractTables.Table("gold.sessions", schema, List.of("first_view_at")),
                VERSION))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("first_view_at");
    assertThatThrownBy(() ->
            ClickHouseTables.createTable(
                new ContractTables.Table("gold.sessions", schema, List.of("session_id")),
                "missing_version"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("missing_version");
  }

  @Test
  @DisplayName("[GOLD-R13] 옮길 줄 모르는 타입이 계약에 생기면 조용히 넘기지 않고 실패한다")
  void rejectsUnsupportedTypes() {
    Schema schema =
        SchemaBuilder.record("WithBytes")
            .fields()
            .requiredString("id")
            .requiredBytes("payload")
            .endRecord();

    assertThatThrownBy(() ->
            ClickHouseTables.createTable(
                new ContractTables.Table("gold.with_bytes", schema, List.of("id")), "id"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("payload");
  }
}
