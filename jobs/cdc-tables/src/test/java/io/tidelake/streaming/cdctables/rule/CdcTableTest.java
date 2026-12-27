package io.tidelake.streaming.cdctables.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.cdctables.Changes;
import io.tidelake.streaming.serialization.ContractSources;
import java.time.Instant;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class CdcTableTest {
  private static CdcTable table(Schema contract, List<String> key, List<String> timestamps) {
    return new CdcTable("things", "t.cdc.things.v1", contract.toString(), key, timestamps);
  }

  private static ContractSources.Source source(String type) {
    Schema schema = SchemaBuilder.record("X").fields().requiredString("id").endRecord();
    return new ContractSources.Source(
        "db.public.things",
        "t.cdc.things.v1",
        List.of("id"),
        List.of(new ContractSources.Column("id", type, false)),
        schema);
  }

  @Test
  @DisplayName("[CDC-R7] 계약의 원천에서 테이블 이름, 토픽, 기본 키, 시각 컬럼을 읽는다")
  void readsTheTableFromTheContract() {
    assertThat(Changes.ORDERS.table()).isEqualTo("orders");
    assertThat(Changes.ORDERS.topic()).isEqualTo("commerce.cdc.orders.v1");
    assertThat(Changes.ORDERS.primaryKey()).containsExactly("order_id");
    assertThat(Changes.ORDERS.timestampColumns()).containsExactly("ordered_at", "updated_at");
    assertThat(Changes.ORDERS.silverIdentifier()).hasToString("silver.orders");
    assertThat(Changes.ORDERS.bronzeIdentifier()).hasToString("bronze.cdc_orders");
    assertThat(Changes.PRODUCTS.timestampColumns()).containsExactly("updated_at");
  }

  @Test
  @DisplayName("[CDC-R7] silver의 컬럼은 원천의 컬럼과 위치 값이고, 식별자는 기본 키다")
  void silverColumnsAreSourceColumnsAndPosition() {
    org.apache.iceberg.Schema products = Changes.PRODUCTS.silverSchema();
    org.apache.iceberg.Schema orders = Changes.ORDERS.silverSchema();

    assertThat(products.columns().stream().map(Types.NestedField::name))
        .containsExactly(
            "product_id", "name", "category", "price", "status", "updated_at", "source_lsn");
    assertThat(products.identifierFieldNames()).containsExactly("product_id");
    assertThat(products.findField("updated_at").type()).isEqualTo(Types.TimestampType.withZone());
    assertThat(products.findField("price").type()).isEqualTo(Types.LongType.get());
    assertThat(products.findField("product_id").isRequired()).isTrue();
    assertThat(products.findField("source_lsn").isOptional()).isTrue();
    assertThat(orders.columns().stream().map(Types.NestedField::name))
        .containsExactly(
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "amount",
            "status",
            "ordered_at",
            "updated_at",
            "source_lsn");
    assertThat(orders.identifierFieldNames()).containsExactly("order_id");
    assertThat(orders.findField("ordered_at").type()).isEqualTo(Types.TimestampType.withZone());
    assertThat(CdcTable.silverPartitionSpec().isUnpartitioned()).isTrue();
  }

  @Test
  @DisplayName("[BRONZE-R10] bronze의 컬럼은 계약의 필드 전부(타입 그대로)와 커밋 시각, Kafka의 위치다")
  void bronzeColumnsAreEveryContractFieldAndThePosition() {
    org.apache.iceberg.Schema bronze = Changes.PRODUCTS.bronzeSchema();

    assertThat(bronze.columns().stream().map(Types.NestedField::name))
        .containsExactly(
            "product_id",
            "name",
            "category",
            "price",
            "status",
            "updated_at",
            "op",
            "source_lsn",
            "source_ts_ms",
            "source_committed_at",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp");
    // bronze는 값을 바꾸지 않는다. 계약에서 문자열인 시각은 문자열로 둔다.
    assertThat(bronze.findField("updated_at").type()).isEqualTo(Types.StringType.get());
    assertThat(bronze.findField("source_ts_ms").type()).isEqualTo(Types.LongType.get());
    assertThat(bronze.findField("op").isOptional()).isTrue();
    assertThat(bronze.findField("source_committed_at").isOptional()).isTrue();
    assertThat(bronze.findField("kafka_offset").isRequired()).isTrue();
    assertThat(bronze.identifierFieldNames()).isEmpty();
  }

  @Test
  @DisplayName("[BRONZE-R11] bronze는 원천의 커밋 시각의 날짜로 나눈다")
  void bronzeIsPartitionedByTheCommitDay() {
    org.apache.iceberg.Schema bronze = Changes.ORDERS.bronzeSchema();

    PartitionSpec spec = CdcTable.bronzePartitionSpec(bronze);

    assertThat(spec.fields()).hasSize(1);
    assertThat(spec.fields().get(0).sourceId())
        .isEqualTo(bronze.findField("source_committed_at").fieldId());
    assertThat(spec.fields().get(0).transform()).hasToString("day");
  }

  @Test
  @DisplayName("[BRONZE-R10] 변경 레코드의 값은 바뀌지 않고 bronze 컬럼 순서로 옮겨진다")
  void bronzeValuesKeepTheRecord() {
    GenericRecord change = Changes.product("product-1", "d", 42L, 15_000L);
    change.put("name", new Utf8("상품 1"));

    assertThat(ChangeRecords.bronzeValues(BRONZE_PRODUCTS, change, 2, 77L, Changes.KAFKA_TIME))
        .containsExactly(
            "product-1",
            "상품 1",
            "books",
            15_000L,
            "ON_SALE",
            Changes.UPDATED_AT,
            "d",
            42L,
            Changes.COMMITTED_MS,
            Instant.ofEpochMilli(Changes.COMMITTED_MS),
            2,
            77L,
            Changes.KAFKA_TIME);
  }

  @Test
  @DisplayName("[BRONZE-R10] 위치 값과 커밋 시각이 없는 레코드는 그 값을 비운 채 bronze에 옮겨진다")
  void bronzeValuesKeepMissingMetadata() {
    GenericRecord change = Changes.product("product-1", null, null, 1L);
    change.put("source_ts_ms", null);

    assertThat(
            ChangeRecords.bronzeValues(BRONZE_PRODUCTS, change, 0, 0L, Changes.KAFKA_TIME)
                .subList(6, 10))
        .containsExactly(null, null, null, null);
  }

  @Test
  @DisplayName("[CDC-R7] 변경 레코드의 값은 silver 컬럼 순서로 옮겨지고 원천이 시각인 컬럼은 시각이 된다")
  void silverValuesFollowTheTableColumns() {
    GenericRecord change = Changes.order("order-1", "u", 42L, 30_000L);
    // 레지스트리에서 읽은 값의 문자열은 String이 아니라 Avro의 Utf8로 온다.
    change.put("status", new Utf8("SHIPPED"));

    assertThat(
            ChangeRecords.silverValues(
                Changes.ORDERS, columns(Changes.ORDERS.silverSchema()), change))
        .containsExactly(
            "order-1",
            "customer-1",
            "product-1",
            2L,
            30_000L,
            "SHIPPED",
            Instant.parse(Changes.ORDERED_AT),
            Instant.parse(Changes.UPDATED_AT),
            42L);
  }

  @Test
  @DisplayName("[CDCOPS-R7] 값은 계약이 아니라 테이블의 컬럼 이름 순서로 옮겨지고, 레코드에 없는 컬럼과 비어 있는 시각은 null이다")
  void valuesFollowTheTableColumnNamesAndMissingAreNull() {
    GenericRecord change = Changes.order("order-1", "u", 42L, 30_000L);
    change.put("ordered_at", null);
    // 계약에 컬럼이 더해지면 잡이 테이블의 끝에 더한다. 옛 레코드에는 그 필드가 없다.
    List<String> silverColumns = List.of("order_id", "source_lsn", "ordered_at", "added");
    List<String> bronzeColumns = List.of("kafka_offset", "order_id", "added", "source_lsn");

    assertThat(ChangeRecords.silverValues(Changes.ORDERS, silverColumns, change))
        .containsExactly("order-1", 42L, null, null);
    assertThat(ChangeRecords.bronzeValues(bronzeColumns, change, 1, 9L, Changes.KAFKA_TIME))
        .containsExactly(9L, "order-1", null, 42L);
  }

  private static final List<String> BRONZE_PRODUCTS = columns(Changes.PRODUCTS.bronzeSchema());

  private static List<String> columns(org.apache.iceberg.Schema schema) {
    return schema.columns().stream().map(Types.NestedField::name).toList();
  }

  @Test
  @DisplayName("[CDC-R7] 종류가 d인 변경만 삭제다. 종류가 없으면 고쳐 쓰기다")
  void onlyDIsADelete() {
    assertThat(ChangeRecords.isDelete(Changes.product("p", "d", 1L, 1L))).isTrue();
    for (String op : new String[] {"c", "u", "r"}) {
      assertThat(ChangeRecords.isDelete(Changes.order("o", op, 1L, 1L))).isFalse();
    }
    assertThat(ChangeRecords.isDelete(Changes.product("p", null, 1L, 1L))).isFalse();
  }

  @Test
  @DisplayName("[CDC-R7] 앞서 반영한 위치보다 앞선 변경만 버린다. 같은 위치는 다시 온 같은 변경이라 반영한다")
  void onlyEarlierPositionsAreStale() {
    assertThat(ChangeRecords.supersedes(10L, null)).isTrue();
    assertThat(ChangeRecords.supersedes(11L, 10L)).isTrue();
    assertThat(ChangeRecords.supersedes(10L, 10L)).isTrue();
    assertThat(ChangeRecords.supersedes(9L, 10L)).isFalse();
  }

  @Test
  @DisplayName("[CDC-R7] 옮길 줄 모르는 타입의 원천 컬럼이 있으면 테이블을 만들지 않고 실패한다")
  void unsupportedSourceColumnTypeFails() {
    assertThat(CdcTable.of(source("text")).timestampColumns()).isEmpty();
    assertThatThrownBy(() -> CdcTable.of(source("numeric")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("db.public.things.id")
        .hasMessageContaining("numeric");
  }

  @Test
  @DisplayName("[CDC-R7] 계약에 옮길 수 없는 타입의 필드가 있거나 기본 키가 레코드에 없으면 실패한다")
  void unsupportedContractFails() {
    Schema withDouble =
        SchemaBuilder.record("X").fields().requiredString("id").requiredDouble("w").endRecord();
    Schema plain = SchemaBuilder.record("X").fields().requiredString("id").endRecord();

    assertThatThrownBy(() -> table(withDouble, List.of("id"), List.of()).silverSchema())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("w");
    assertThatThrownBy(() -> table(plain, List.of("missing"), List.of()).silverSchema())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("missing");
  }
}
