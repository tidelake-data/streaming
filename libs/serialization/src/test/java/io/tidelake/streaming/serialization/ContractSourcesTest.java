package io.tidelake.streaming.serialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ContractSourcesTest {
  private static final List<String> SOURCES =
      List.of(
          "# 설명 줄",
          "",
          "[sources.\"shop.public.items\"]",
          "topic = \"shop.cdc.items.v1\"",
          "primary_key = [\"shop_id\", \"item_id\"]",
          "description = \"품목\"",
          "columns = [",
          "  { name = \"shop_id\", type = \"text\", nullable = false },",
          "  { name = \"item_id\", type = \"bigint\", nullable = false },",
          "  { name = \"note\", type = \"text\", nullable = true }",
          "]",
          "",
          "[sources.\"shop.public.tags\"]",
          "topic = \"shop.cdc.tags.v1\"",
          "primary_key = [\"tag\"]",
          "columns = [",
          "  { name = \"tag\", type = \"text\", nullable = false },",
          "]");

  @Test
  @DisplayName("[CDC-R3] 계약의 원천 셋은 토픽, 기본 키, 컬럼 타입, 변경 레코드의 스키마를 가진다")
  void readsTheSourcesOfTheContract() {
    ContractSources.Source orders = ContractSources.source("commerce.public.orders");

    assertThat(orders.table()).isEqualTo("orders");
    assertThat(orders.topic()).isEqualTo("commerce.cdc.orders.v1");
    assertThat(orders.primaryKey()).containsExactly("order_id");
    assertThat(orders.columns())
        .contains(
            new ContractSources.Column("order_id", "text", false),
            new ContractSources.Column("amount", "bigint", false),
            new ContractSources.Column("ordered_at", "timestamptz", false));
    assertThat(orders.schema().getName()).isEqualTo("OrderChange");
    assertThat(orders.schema().getFields().stream().map(Schema.Field::name))
        .startsWith(
            orders.columns().stream().map(ContractSources.Column::name).toArray(String[]::new));
    for (String table : List.of("products", "customers")) {
      ContractSources.Source source = ContractSources.source("commerce.public." + table);
      assertThat(source.topic()).isEqualTo("commerce.cdc." + table + ".v1");
      assertThat(source.schema().getNamespace()).isEqualTo("etl.commerce.cdc.v1");
    }
  }

  @Test
  @DisplayName("[CDC-R3] 계약에 없는 원천을 물으면 실패한다")
  void unknownSourceFails() {
    assertThatThrownBy(() -> ContractSources.source("commerce.public.nothing"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("commerce.public.nothing");
  }

  @Test
  @DisplayName("[CDC-R3] 원천마다 토픽, 기본 키(여러 컬럼 포함), 컬럼의 순서와 null 허용을 읽는다")
  void parsesEverySource() {
    Map<String, ContractSources.Entry> sources = ContractSources.parseSources(SOURCES);

    assertThat(sources.keySet()).containsExactly("shop.public.items", "shop.public.tags");
    ContractSources.Entry items = sources.get("shop.public.items");
    assertThat(items.topic()).isEqualTo("shop.cdc.items.v1");
    assertThat(items.primaryKey()).containsExactly("shop_id", "item_id");
    assertThat(items.columns())
        .containsExactly(
            new ContractSources.Column("shop_id", "text", false),
            new ContractSources.Column("item_id", "bigint", false),
            new ContractSources.Column("note", "text", true));
    assertThat(sources.get("shop.public.tags").columns()).hasSize(1);
  }

  @Test
  @DisplayName("[CDC-R3] 원천 정의에 모르는 모양의 줄이 있으면 넘기지 않고 실패한다")
  void unsupportedSourceLinesFail() {
    assertThatThrownBy(() -> ContractSources.parseSources(List.of("topic = \"t\"")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("topic");
    assertThatThrownBy(
            () -> ContractSources.parseSources(List.of("[sources.\"a.b.c\"]", "partitions = 3")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partitions");
    assertThatThrownBy(() ->
            ContractSources.parseSources(
                List.of("[sources.\"a.b.c\"]", "columns = [", "  { name = \"x\" },", "]")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("name");
  }

  @Test
  @DisplayName("[CDC-R3] 토픽, 기본 키, 컬럼 중 하나라도 없는 원천은 실패한다")
  void incompleteSourceFails() {
    assertThatThrownBy(() ->
            ContractSources.parseSources(
                List.of("[sources.\"a.b.c\"]", "topic = \"t\"", "[sources.\"a.b.d\"]")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("a.b.c");
    assertThatThrownBy(() ->
            ContractSources.parseSources(List.of("[sources.\"a.b.c\"]", "primary_key = [\"k\"]")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("a.b.c");
  }

  @Test
  @DisplayName("[CDC-R3] 토픽 정의에서 토픽마다 스키마 파일의 경로를 읽고, 모르는 줄은 실패한다")
  void parsesTopicSchemas() {
    Map<String, String> schemas =
        ContractSources.parseTopicSchemas(
            List.of(
                "# 설명",
                "[topics.\"a.v1\"]",
                "schema = \"schemas/A.avsc\"",
                "key = \"id\"",
                "",
                "[topics.\"b.v1\"]",
                "schema = \"schemas/B.avsc\"",
                "description = \"키 없는 토픽\""));

    assertThat(schemas)
        .containsExactly(Map.entry("a.v1", "schemas/A.avsc"), Map.entry("b.v1", "schemas/B.avsc"));
    assertThatThrownBy(() -> ContractSources.parseTopicSchemas(List.of("schema = \"x\"")))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(
            () -> ContractSources.parseTopicSchemas(List.of("[topics.\"a.v1\"]", "partitions = 3")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partitions");
  }
}
