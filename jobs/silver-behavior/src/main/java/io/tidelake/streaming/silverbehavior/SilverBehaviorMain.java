package io.tidelake.streaming.silverbehavior;

import io.tidelake.streaming.connectors.DlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.RegistrySchemas;
import io.tidelake.streaming.silverbehavior.rule.SilverSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;

/** 진입점. 설정을 읽고 source, 토폴로지, sink를 연결해 실행한다. */
public final class SilverBehaviorMain {
  private SilverBehaviorMain() {}

  public static void main(String[] args) throws Exception {
    SilverBehaviorConfig config = SilverBehaviorConfig.fromEnv(System.getenv());
    Schema silverSchema = SilverSchema.tableSchema(ContractSchemas.userBehaviorEvent());

    CatalogLoader catalogLoader = config.catalog().loader();
    Catalog catalog = catalogLoader.loadCatalog();
    IcebergTables.ensure(
        catalog,
        SilverBehaviorTopology.SILVER_TABLE,
        silverSchema,
        SilverSchema.partitionSpec(silverSchema));
    // bronze 테이블이 아직 없으면 여기서 실패하고, 오퍼레이터가 잡을 다시 시작한다.
    RowType bronzeType =
        FlinkSchemaUtil.convert(catalog.loadTable(SilverBehaviorTopology.BRONZE_TABLE).schema());

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). silver에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.timing().checkpointInterval().toMillis());

    SilverBehaviorConfig.Registry registry = config.registry();
    SilverBehaviorTopology.build(
        SilverBehaviorTopology.read(
            env,
            SilverBehaviorTopology.source(
                TableLoader.fromCatalog(catalogLoader, SilverBehaviorTopology.BRONZE_TABLE),
                config.timing().monitorInterval()),
            bronzeType),
        bronzeType,
        FlinkSchemaUtil.convert(silverSchema),
        new SilverBehaviorTopology.Settings(
            RegistrySchemas.factory(registry.url(), registry.user(), registry.password()),
            config.timing().limits(),
            config.topics().source(),
            config.topics().dlq()),
        TableLoader.fromCatalog(catalogLoader, SilverBehaviorTopology.SILVER_TABLE),
        DlqSink.create(config.kafka(), config.topics().dlq()));
    env.execute(SilverBehaviorTopology.JOB);
  }
}
