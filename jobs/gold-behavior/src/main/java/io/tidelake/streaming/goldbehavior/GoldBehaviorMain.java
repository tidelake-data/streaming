package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.connectors.ClickHouseSinks;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import io.tidelake.streaming.serialization.ContractTables;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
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
            target(config, catalogLoader, catalog, GoldSchema.SESSION_FUNNEL),
            target(config, catalogLoader, catalog, GoldSchema.CATEGORY_ACTIVITY));
    // bronze의 CDC 테이블은 cdc-tables가 만든다. 아직 없으면 여기서 실패하고 오퍼레이터가 잡을 다시 시작한다.
    RowType productsType =
        FlinkSchemaUtil.convert(catalog.loadTable(GoldBehaviorTopology.PRODUCTS_TABLE).schema());
    RowType ordersType =
        FlinkSchemaUtil.convert(catalog.loadTable(GoldBehaviorTopology.ORDERS_TABLE).schema());

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). Iceberg gold에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.timing().checkpointInterval().toMillis());
    GoldBehaviorTopology.Cdc cdc =
        new GoldBehaviorTopology.Cdc(
            cdc(env, config, catalogLoader, GoldBehaviorTopology.PRODUCTS_TABLE, productsType),
            productsType,
            cdc(env, config, catalogLoader, GoldBehaviorTopology.ORDERS_TABLE, ordersType),
            ordersType);
    GoldBehaviorTopology.build(
        GoldBehaviorTopology.read(
            env,
            GoldBehaviorTopology.source(
                TableLoader.fromCatalog(catalogLoader, GoldBehaviorTopology.SILVER_TABLE),
                config.timing().monitorInterval()),
            silverType),
        silverType,
        cdc,
        config.settings(env.getParallelism()),
        targets);
    env.execute(GoldBehaviorTopology.JOB);
  }

  /** bronze의 CDC 테이블 하나를 이어 읽는 입력(ENRICH-R13). 확인 주기는 silver와 같다. */
  private static DataStream<RowData> cdc(
      StreamExecutionEnvironment env,
      GoldBehaviorConfig config,
      CatalogLoader catalogLoader,
      TableIdentifier table,
      RowType type) {
    String uid =
        table.equals(GoldBehaviorTopology.PRODUCTS_TABLE)
            ? GoldBehaviorTopology.PRODUCTS_SOURCE_UID
            : GoldBehaviorTopology.ORDERS_SOURCE_UID;
    return GoldBehaviorTopology.readCdc(
        env,
        GoldBehaviorTopology.cdcSource(
            TableLoader.fromCatalog(catalogLoader, table), config.timing().monitorInterval()),
        type,
        table.toString(),
        uid);
  }

  /**
   * 계약의 테이블 하나를 Iceberg와 ClickHouse 양쪽에 준비하고 적재 대상으로 묶는다(GOLD-R13). ClickHouse의 버전 컬럼은 계약의
   * version이다 (ENRICH-R10).
   */
  private static GoldBehaviorTopology.Target target(
      GoldBehaviorConfig config, CatalogLoader catalogLoader, Catalog catalog, String name) {
    ContractTables.Table contract = ContractTables.table(name);
    Schema schema = GoldSchema.tableSchema(contract);
    TableIdentifier identifier = TableIdentifier.of(contract.namespace(), contract.shortName());
    IcebergTables.ensure(catalog, identifier, schema, GoldSchema.partitionSpec(schema));
    ClickHouseSinks.ensureTable(config.clickhouse(), contract, contract.version());
    RowType rowType = FlinkSchemaUtil.convert(schema);
    return new GoldBehaviorTopology.Target(
        rowType,
        TableLoader.fromCatalog(catalogLoader, identifier),
        ClickHouseSinks.rows(config.clickhouse(), contract, rowType));
  }
}
