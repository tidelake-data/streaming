package io.tidelake.streaming.serialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ContractTablesTest {
  @Test
  @DisplayName("[GOLD-R13] gold 세 테이블의 키와 스키마를 계약의 tables.toml에서 읽는다")
  void readsKeysAndSchemasOfTheGoldTables() {
    ContractTables.Table counts = ContractTables.table("gold.behavior_counts_1m");
    ContractTables.Table products = ContractTables.table("gold.product_activity_1m");
    ContractTables.Table sessions = ContractTables.table("gold.session_funnel");

    assertThat(counts.key()).containsExactly("window_start", "event_type", "platform");
    assertThat(counts.schema().getName()).isEqualTo("BehaviorCount1m");
    assertThat(products.key()).containsExactly("window_start", "product_id");
    assertThat(products.schema().getName()).isEqualTo("ProductActivity1m");
    assertThat(sessions.key()).containsExactly("session_id");
    assertThat(sessions.schema().getName()).isEqualTo("SessionFunnel");
  }

  @Test
  @DisplayName("[GOLD-R13] 테이블 이름은 네임스페이스와 이름으로 나뉜다")
  void splitsTheNameIntoNamespaceAndTable() {
    ContractTables.Table counts = ContractTables.table("gold.behavior_counts_1m");

    assertThat(counts.namespace()).isEqualTo("gold");
    assertThat(counts.shortName()).isEqualTo("behavior_counts_1m");
  }

  @Test
  @DisplayName("[GOLD-R13] 계약에 없는 테이블을 찾으면 실패한다")
  void rejectsATableThatIsNotInTheContract() {
    assertThatThrownBy(() -> ContractTables.table("gold.unknown"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("gold.unknown");
  }

  @Test
  @DisplayName("[GOLD-R13] 주석과 빈 줄, 설명은 넘기고 스키마 경로와 키를 읽는다")
  void parsesSchemaPathAndKey() {
    Map<String, ContractTables.Entry> tables =
        ContractTables.parse(
            List.of(
                "# 주석",
                "",
                "[tables.\"gold.a\"]",
                "schema = \"schemas/a.avsc\"",
                "key = [\"x\", \"y\"]",
                "description = \"설명 = [대괄호]\"",
                "",
                "[tables.\"gold.b\"]",
                "schema = \"schemas/b.avsc\"",
                "key = [\"z\"]"));

    assertThat(tables)
        .containsOnly(
            Map.entry("gold.a", new ContractTables.Entry("schemas/a.avsc", List.of("x", "y"))),
            Map.entry("gold.b", new ContractTables.Entry("schemas/b.avsc", List.of("z"))));
  }

  @Test
  @DisplayName("[GOLD-R13] 읽을 줄 모르는 줄이 생기면 조용히 넘기지 않고 실패한다")
  void rejectsLinesItDoesNotUnderstand() {
    assertThatThrownBy(() ->
            ContractTables.parse(
                List.of(
                    "[tables.\"gold.a\"]",
                    "schema = \"schemas/a.avsc\"",
                    "key = [\"x\"]",
                    "partition = \"day\"")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partition");
    assertThatThrownBy(() -> ContractTables.parse(List.of("schema = \"schemas/a.avsc\"")))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  @DisplayName("[GOLD-R13] 스키마 경로나 키가 빠진 테이블은 실패한다")
  void rejectsATableWithoutSchemaOrKey() {
    assertThatThrownBy(() -> ContractTables.parse(List.of("[tables.\"gold.a\"]", "key = [\"x\"]")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("gold.a");
    assertThatThrownBy(() ->
            ContractTables.parse(
                List.of("[tables.\"gold.a\"]", "schema = \"schemas/a.avsc\"", "key = []")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("gold.a");
  }
}
