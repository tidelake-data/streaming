package io.tidelake.streaming.silverproducts.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.silverproducts.Changes;
import java.time.Instant;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ProductChangesTest {
  private final Schema contract = ContractSchemas.productChange();

  @Test
  @DisplayName("[CDC-R7] silver.products의 컬럼은 원천의 컬럼과 위치 값이고, 식별자는 product_id다")
  void tableColumnsAreSourceColumnsAndPosition() {
    org.apache.iceberg.Schema table = ProductSchema.tableSchema(contract);

    assertThat(table.columns().stream().map(Types.NestedField::name))
        .containsExactly(
            "product_id", "name", "category", "price", "status", "updated_at", "source_lsn");
    assertThat(table.identifierFieldNames()).containsExactly("product_id");
    assertThat(table.findField("updated_at").type()).isEqualTo(Types.TimestampType.withZone());
    assertThat(table.findField("price").type()).isEqualTo(Types.LongType.get());
    assertThat(table.findField("product_id").isRequired()).isTrue();
    assertThat(table.findField("source_lsn").isOptional()).isTrue();
    assertThat(ProductSchema.partitionSpec().isUnpartitioned()).isTrue();
  }

  @Test
  @DisplayName("[CDC-R7] 변경 레코드의 값은 테이블 컬럼 순서로 옮겨지고 수정 시각은 시각이 된다")
  void valuesFollowTheTableColumns() {
    GenericRecord change = Changes.change("product-1", "u", 42L, 15_000L);
    // 레지스트리에서 읽은 값의 문자열은 String이 아니라 Avro의 Utf8로 온다.
    change.put("name", new Utf8("상품 1"));

    assertThat(ProductChanges.tableValues(change))
        .containsExactly(
            "product-1",
            "상품 1",
            "books",
            15_000L,
            "ON_SALE",
            Instant.parse("2026-12-23T03:00:00.123456Z"),
            42L);
  }

  @Test
  @DisplayName("[CDC-R7] 위치 값이 없는 변경은 가장 앞선 것(0)으로 다룬다")
  void missingPositionIsTheEarliest() {
    assertThat(ProductChanges.tableValues(Changes.change("product-1", "r", null, 1L)))
        .last()
        .isEqualTo(0L);
  }

  @Test
  @DisplayName("[CDC-R7] 종류가 d인 변경만 삭제다. 종류가 없으면 고쳐 쓰기다")
  void onlyDIsADelete() {
    assertThat(ProductChanges.isDelete(Changes.change("p", "d", 1L, 1L))).isTrue();
    assertThat(ProductChanges.isDelete(Changes.change("p", new Utf8("d").toString(), 1L, 1L)))
        .isTrue();
    for (String op : new String[] {"c", "u", "r"}) {
      assertThat(ProductChanges.isDelete(Changes.change("p", op, 1L, 1L))).isFalse();
    }
    assertThat(ProductChanges.isDelete(Changes.change("p", null, 1L, 1L))).isFalse();
  }

  @Test
  @DisplayName("[CDC-R7] 앞서 반영한 위치보다 앞선 변경만 버린다. 같은 위치는 다시 온 같은 변경이라 반영한다")
  void onlyEarlierPositionsAreStale() {
    assertThat(ProductChanges.supersedes(10L, null)).isTrue();
    assertThat(ProductChanges.supersedes(11L, 10L)).isTrue();
    assertThat(ProductChanges.supersedes(10L, 10L)).isTrue();
    assertThat(ProductChanges.supersedes(9L, 10L)).isFalse();
  }

  @Test
  @DisplayName("[CDC-R7] 계약에 옮길 수 없는 타입의 필드가 생기면 테이블을 만들지 않고 실패한다")
  void unsupportedContractTypeFails() {
    Schema withDouble =
        SchemaBuilder.record("X")
            .fields()
            .requiredString("product_id")
            .requiredDouble("w")
            .endRecord();

    assertThatThrownBy(() -> ProductSchema.tableSchema(withDouble))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("w");
  }
}
