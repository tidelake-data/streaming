package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.connectors.ClickHouseSinks;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import io.tidelake.streaming.serialization.ContractTables;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;

/** 진입점. 설정을 읽고 테이블을 준비한 뒤 source, 토폴로지, sink를 연결해 실행한다. */
public final class GoldBehaviorMain {
  private GoldBehaviorMain() {}

  public static void main(String[] args) throws Exception {
    GoldBehaviorConfig config = GoldBehaviorConfig.fromEnv(System.getenv());
    CatalogLoader catalogLoader = config.catalog().loader();
    Catalog catalog = catalogLoader.loadCatalog();
    // silver 테이블이 아직 없으면 여기서 실패하고, 오퍼레이터가 잡을 다시 시작한다.
    RowType silverType =
        FlinkSchemaUtil.convert(catalog.loadTable(GoldBehaviorTopology.SILVER_TABLE).schema());
    GoldBehaviorTopology.Targets targets =
        new GoldBehaviorTopology.Targets(
            target(config, catalogLoader, catalog, GoldSchema.BEHAVIOR_COUNTS),
            target(config, catalogLoader, catalog, GoldSchema.PRODUCT_ACTIVITY),
            target(config, catalogLoader, catalog, GoldSchema.SESSION_FUNNEL));

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). Iceberg gold에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.timing().checkpointInterval().toMillis());
    GoldBehaviorTopology.build(
        GoldBehaviorTopology.read(
            env,
            GoldBehaviorTopology.source(
                TableLoader.fromCatalog(catalogLoader, GoldBehaviorTopology.SILVER_TABLE),
                config.timing().monitorInterval()),
            silverType),
        silverType,
        config.settings(env.getParallelism()),
        targets);
    env.execute(GoldBehaviorTopology.JOB);
  }

  /** 계약의 테이블 하나를 Iceberg와 ClickHouse 양쪽에 준비하고 적재 대상으로 묶는다(GOLD-R13). */
  private static GoldBehaviorTopology.Target target(
      GoldBehaviorConfig config, CatalogLoader catalogLoader, Catalog catalog, String name) {
    ContractTables.Table contract = ContractTables.table(name);
    Schema schema = GoldSchema.tableSchema(contract);
    TableIdentifier identifier = TableIdentifier.of(contract.namespace(), contract.shortName());
    IcebergTables.ensure(catalog, identifier, schema, GoldSchema.partitionSpec(schema));
    ClickHouseSinks.ensureTable(config.clickhouse(), contract, GoldSchema.EVENT_COUNT);
    RowType rowType = FlinkSchemaUtil.convert(schema);
    return new GoldBehaviorTopology.Target(
        rowType,
        TableLoader.fromCatalog(catalogLoader, identifier),
        ClickHouseSinks.rows(config.clickhouse(), contract, rowType));
  }
}
