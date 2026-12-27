package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.serialization.ContractSchemas;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class IcebergTablesTest {
  private static final TableIdentifier ID = TableIdentifier.of("bronze", "behavior_events");
  private final Schema schema = new Schema(ContractColumns.of(ContractSchemas.userBehaviorEvent()));
  private final PartitionSpec spec = PartitionSpec.builderFor(schema).day("occurred_at").build();

  private static InMemoryCatalog catalog() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    return catalog;
  }

  @Test
  @DisplayName("[BRONZE-R3] 테이블이 없으면 날짜 파티션으로 만든다")
  void createsNamespaceAndPartitionedTable() {
    InMemoryCatalog catalog = catalog();

    IcebergTables.ensure(catalog, ID, schema, spec);

    Table table = catalog.loadTable(ID);
    assertThat(table.schema().columns()).hasSameSizeAs(schema.columns());
    assertThat(table.spec().fields()).hasSize(1);
    assertThat(table.spec().fields().get(0).transform().toString()).isEqualTo("day");
  }

  @Test
  @DisplayName("[BRONZE-R1] 테이블이 이미 있으면 건드리지 않는다")
  void leavesExistingTableAlone() {
    InMemoryCatalog catalog = catalog();
    IcebergTables.ensure(catalog, ID, schema, spec);
    String location = catalog.loadTable(ID).location();
    long created = catalog.loadTable(ID).history().size();

    IcebergTables.ensure(catalog, ID, schema, spec);

    assertThat(catalog.loadTable(ID).location()).isEqualTo(location);
    assertThat((long) catalog.loadTable(ID).history().size()).isEqualTo(created);
  }

  private static final TableIdentifier CDC = TableIdentifier.of("silver", "products");
  private static final Schema OLD =
      new Schema(
          List.of(
              Types.NestedField.required(1, "product_id", Types.StringType.get()),
              Types.NestedField.optional(2, "source_lsn", Types.LongType.get())),
          Set.of(1));

  @Test
  @DisplayName("[CDCOPS-R7] 계약에 더해진 null 허용 컬럼을 테이블의 끝에 더하고, 있던 컬럼과 식별자는 그대로 둔다")
  void addsMissingOptionalColumnsAtTheEnd() {
    InMemoryCatalog catalog = catalog();
    IcebergTables.ensure(catalog, CDC, OLD, PartitionSpec.unpartitioned());
    Schema wanted =
        new Schema(
            List.of(
                Types.NestedField.required(1, "product_id", Types.StringType.get()),
                Types.NestedField.optional(2, "note", Types.StringType.get()),
                Types.NestedField.optional(3, "source_lsn", Types.LongType.get())),
            Set.of(1));

    Schema result = IcebergTables.addMissingColumns(catalog, CDC, wanted);

    Schema stored = catalog.loadTable(CDC).schema();
    assertThat(stored.columns().stream().map(Types.NestedField::name))
        .containsExactly("product_id", "source_lsn", "note");
    assertThat(stored.findField("note").isOptional()).isTrue();
    assertThat(stored.findField("note").type()).isEqualTo(Types.StringType.get());
    // 있던 컬럼의 번호가 그대로여야 옛 데이터 파일을 읽는다.
    assertThat(stored.findField("source_lsn").fieldId()).isEqualTo(2);
    assertThat(stored.identifierFieldNames()).containsExactly("product_id");
    assertThat(result.sameSchema(stored)).isTrue();
  }

  @Test
  @DisplayName("[CDCOPS-R7] 더할 컬럼이 없으면 테이블의 스키마를 바꾸지 않는다")
  void leavesTheSchemaAloneWhenNothingIsMissing() {
    InMemoryCatalog catalog = catalog();
    IcebergTables.ensure(catalog, CDC, OLD, PartitionSpec.unpartitioned());
    int schemaId = catalog.loadTable(CDC).schema().schemaId();

    Schema result = IcebergTables.addMissingColumns(catalog, CDC, OLD);

    assertThat(catalog.loadTable(CDC).schema().schemaId()).isEqualTo(schemaId);
    assertThat(catalog.loadTable(CDC).schemas()).hasSize(1);
    assertThat(result.sameSchema(OLD)).isTrue();
  }

  @Test
  @DisplayName("[CDCOPS-R7] null을 허용하지 않는 컬럼은 있던 행에 값이 없으므로 더하지 않고 실패한다")
  void refusesToAddARequiredColumn() {
    InMemoryCatalog catalog = catalog();
    IcebergTables.ensure(catalog, CDC, OLD, PartitionSpec.unpartitioned());
    Schema wanted =
        new Schema(
            List.of(
                Types.NestedField.required(1, "product_id", Types.StringType.get()),
                Types.NestedField.optional(2, "source_lsn", Types.LongType.get()),
                Types.NestedField.required(3, "grade", Types.StringType.get())),
            Set.of(1));

    assertThatThrownBy(() -> IcebergTables.addMissingColumns(catalog, CDC, wanted))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("grade")
        .hasMessageContaining("silver.products");
    assertThat(catalog.loadTable(CDC).schema().findField("grade")).isNull();
  }
}
