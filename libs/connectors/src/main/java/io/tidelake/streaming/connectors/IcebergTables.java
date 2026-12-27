package io.tidelake.streaming.connectors;

import java.util.List;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.types.Types;

/** 잡이 쓰는 테이블을 준비한다. */
public final class IcebergTables {
  private IcebergTables() {}

  /** 테이블이 없으면 만든다. 있으면 건드리지 않는다. */
  public static void ensure(
      Catalog catalog, TableIdentifier identifier, Schema schema, PartitionSpec spec) {
    if (catalog instanceof SupportsNamespaces namespaces
        && !namespaces.namespaceExists(identifier.namespace())) {
      try {
        namespaces.createNamespace(identifier.namespace());
      } catch (AlreadyExistsException e) {
        // 다른 잡이 먼저 만들었다. 원하던 상태다.
      }
    }
    if (!catalog.tableExists(identifier)) {
      try {
        catalog.createTable(identifier, schema, spec);
      } catch (AlreadyExistsException e) {
        // 다른 잡이 먼저 만들었다. 원하던 상태다.
      }
    }
  }

  /**
   * 원하는 스키마에 있고 테이블에 없는 최상위 컬럼을 테이블의 끝에 더하고, 그 뒤의 테이블 스키마를 돌려준다(CDCOPS-R7). 더할 것이 없으면 테이블을 건드리지
   * 않는다.
   *
   * <p>있는 컬럼은 이름으로 맞추고 번호와 순서를 바꾸지 않는다. 그래야 옛 데이터 파일을 그대로 읽고, 옛 행의 새 컬럼은 null로 읽힌다. null을 허용하지 않는
   * 컬럼은 옛 행에 넣을 값이 없으므로 더하지 않고 실패한다(계약에서는 major 변경이다).
   */
  public static Schema addMissingColumns(
      Catalog catalog, TableIdentifier identifier, Schema wanted) {
    Table table = catalog.loadTable(identifier);
    List<Types.NestedField> missing =
        wanted.columns().stream()
            .filter(column -> table.schema().findField(column.name()) == null)
            .toList();
    if (missing.isEmpty()) {
      return table.schema();
    }
    List<String> required =
        missing.stream()
            .filter(Types.NestedField::isRequired)
            .map(Types.NestedField::name)
            .toList();
    if (!required.isEmpty()) {
      throw new IllegalStateException(
          "cannot add required columns " + required + " to existing table " + identifier);
    }
    UpdateSchema update = table.updateSchema();
    for (Types.NestedField column : missing) {
      update.addColumn(column.name(), column.type(), column.doc());
    }
    update.commit();
    return catalog.loadTable(identifier).schema();
  }
}
