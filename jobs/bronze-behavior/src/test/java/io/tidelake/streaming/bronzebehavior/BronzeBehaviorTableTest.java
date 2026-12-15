package io.tidelake.streaming.bronzebehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.bronzebehavior.rule.BronzeSchema;
import io.tidelake.streaming.serialization.ContractFixtures;
import java.util.Map;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class BronzeBehaviorTableTest {
  private static final TableIdentifier ID = TableIdentifier.of("bronze", "behavior_events");
  private final Schema schema = BronzeSchema.tableSchema(ContractFixtures.schema());
  private final PartitionSpec spec = BronzeSchema.partitionSpec(schema);

  private static InMemoryCatalog catalog() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    return catalog;
  }

  @Test
  @DisplayName("[BRONZE-R3] 테이블이 없으면 날짜 파티션으로 만든다")
  void createsNamespaceAndPartitionedTable() {
    InMemoryCatalog catalog = catalog();

    BronzeBehaviorTable.ensure(catalog, ID, schema, spec);

    Table table = catalog.loadTable(ID);
    assertThat(table.schema().columns()).hasSameSizeAs(schema.columns());
    assertThat(table.spec().fields()).hasSize(1);
    assertThat(table.spec().fields().get(0).transform().toString()).isEqualTo("day");
  }

  @Test
  @DisplayName("[BRONZE-R1] 테이블이 이미 있으면 건드리지 않는다")
  void leavesExistingTableAlone() {
    InMemoryCatalog catalog = catalog();
    BronzeBehaviorTable.ensure(catalog, ID, schema, spec);
    String location = catalog.loadTable(ID).location();
    long created = catalog.loadTable(ID).history().size();

    BronzeBehaviorTable.ensure(catalog, ID, schema, spec);

    assertThat(catalog.loadTable(ID).location()).isEqualTo(location);
    assertThat((long) catalog.loadTable(ID).history().size()).isEqualTo(created);
  }
}
