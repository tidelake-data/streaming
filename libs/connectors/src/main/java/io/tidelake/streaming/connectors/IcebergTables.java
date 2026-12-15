package io.tidelake.streaming.connectors;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;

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
}
