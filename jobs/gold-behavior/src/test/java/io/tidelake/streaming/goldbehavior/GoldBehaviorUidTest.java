package io.tidelake.streaming.goldbehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.connectors.OperatorUids;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 잡을 띄우지 않고 그래프만 만들어 연산자의 uid를 본다. */
class GoldBehaviorUidTest {
  private static final Duration MONITOR = Duration.ofSeconds(1);

  // 배포된 잡의 체크포인트가 이 값에 묶인다. 이미 있는 값을 바꾸거나 지우면 last-state 배포가 실패한다.
  private static final List<String> UIDS =
      List.of(
          "gold-behavior-source",
          "gold-behavior-products-source",
          "gold-behavior-orders-source",
          "gold-behavior-to-event",
          "gold-behavior-counts-partial",
          "gold-behavior-counts-merge",
          "gold-behavior-counts-rows",
          "gold-behavior-counts-iceberg-writer",
          "gold-behavior-counts-iceberg-committer",
          "gold-behavior-counts-iceberg-dummysink",
          "gold-behavior-counts-clickhouse",
          "gold-behavior-with-product",
          "gold-behavior-products-partial",
          "gold-behavior-products-merge",
          "gold-behavior-products-rows",
          "gold-behavior-products-iceberg-writer",
          "gold-behavior-products-iceberg-committer",
          "gold-behavior-products-iceberg-dummysink",
          "gold-behavior-products-clickhouse",
          "gold-behavior-sessions",
          "gold-behavior-sessions-rows",
          "gold-behavior-sessions-iceberg-writer",
          "gold-behavior-sessions-iceberg-committer",
          "gold-behavior-sessions-iceberg-dummysink",
          "gold-behavior-sessions-clickhouse",
          "gold-behavior-enrich-with-product",
          "gold-behavior-event-facts",
          "gold-behavior-order-facts",
          "gold-behavior-product-versions",
          "gold-behavior-replicate-versions",
          "gold-behavior-categories-join",
          "gold-behavior-categories-partial",
          "gold-behavior-categories-merge",
          "gold-behavior-categories-emitted-at",
          "gold-behavior-categories-rows",
          "gold-behavior-categories-iceberg-writer",
          "gold-behavior-categories-iceberg-committer",
          "gold-behavior-categories-iceberg-dummysink",
          "gold-behavior-categories-clickhouse");

  @TempDir Path warehouse;

  private TableLoader create(TableIdentifier id, Schema schema) throws Exception {
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
      IcebergTables.ensure(catalog, id, schema, PartitionSpec.unpartitioned());
      return TableLoader.fromHadoopTable(catalog.loadTable(id).location());
    }
  }

  private DataStream<RowData> cdc(
      StreamExecutionEnvironment env, TableIdentifier id, String source, String uid)
      throws Exception {
    return GoldBehaviorTopology.readCdc(
        env,
        GoldBehaviorTopology.cdcSource(create(id, CdcBronzeTableFixture.schema(source)), MONITOR),
        CdcBronzeTableFixture.rowType(source),
        id.toString(),
        uid);
  }

  @Test
  @DisplayName("모든 연산자에 uid가 있고 그 목록이 고정 목록과 같다")
  void everyOperatorKeepsItsFixedUid() throws Exception {
    StreamExecutionEnvironment env = OperatorUids.environment();
    RowType silverType = SilverTableFixture.rowType();
    GoldBehaviorTopology.Cdc cdc =
        new GoldBehaviorTopology.Cdc(
            cdc(
                env,
                GoldBehaviorTopology.PRODUCTS_TABLE,
                CdcBronzeTableFixture.PRODUCTS,
                GoldBehaviorTopology.PRODUCTS_SOURCE_UID),
            CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.PRODUCTS),
            cdc(
                env,
                GoldBehaviorTopology.ORDERS_TABLE,
                CdcBronzeTableFixture.ORDERS,
                GoldBehaviorTopology.ORDERS_SOURCE_UID),
            CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.ORDERS));
    GoldBehaviorTopology.build(
        GoldBehaviorTopology.read(
            env,
            GoldBehaviorTopology.source(
                create(GoldBehaviorTopology.SILVER_TABLE, SilverTableFixture.schema()), MONITOR),
            silverType),
        silverType,
        cdc,
        GoldBehaviorTopologyTest.SETTINGS,
        GoldTableFixture.create(warehouse));

    assertThat(OperatorUids.of(env)).containsExactlyInAnyOrderElementsOf(UIDS);
  }
}
