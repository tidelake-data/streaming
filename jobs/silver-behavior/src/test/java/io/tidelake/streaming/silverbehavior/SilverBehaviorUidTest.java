package io.tidelake.streaming.silverbehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.DlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.connectors.KafkaSettings;
import io.tidelake.streaming.connectors.OperatorUids;
import io.tidelake.streaming.serialization.ContractFixtures;
import io.tidelake.streaming.silverbehavior.rule.SilverSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 잡을 띄우지 않고 그래프만 만들어 연산자의 uid를 본다. */
class SilverBehaviorUidTest {
  // 배포된 잡의 체크포인트가 이 값에 묶인다. 이미 있는 값을 바꾸거나 지우면 last-state 배포가 실패한다.
  private static final List<String> UIDS =
      List.of(
          "silver-behavior-source",
          "silver-behavior-judge",
          "silver-behavior-dlq",
          "Sink Committer: silver-behavior-dlq",
          "silver-behavior-dedup",
          "silver-behavior-sink-writer",
          "silver-behavior-sink-committer",
          "silver-behavior-sink-dummysink");

  @TempDir Path warehouse;

  private static Table createBronze(Path directory) throws Exception {
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), directory.toUri().toString())) {
      IcebergTables.ensure(
          catalog,
          SilverBehaviorTopology.BRONZE_TABLE,
          BronzeTableFixture.schema(),
          PartitionSpec.unpartitioned());
      return catalog.loadTable(SilverBehaviorTopology.BRONZE_TABLE);
    }
  }

  @Test
  @DisplayName("모든 연산자에 uid가 있고 그 목록이 고정 목록과 같다")
  void everyOperatorKeepsItsFixedUid() throws Exception {
    Schema silverSchema = SilverSchema.tableSchema(ContractFixtures.schema());
    Table bronze = createBronze(warehouse);
    Table silver = SilverBehaviorTopologyTest.createSilver(warehouse, silverSchema);
    StreamExecutionEnvironment env = OperatorUids.environment();
    SilverBehaviorTopology.build(
        SilverBehaviorTopology.read(
            env,
            SilverBehaviorTopology.source(
                TableLoader.fromHadoopTable(bronze.location()), Duration.ofSeconds(1)),
            BronzeTableFixture.rowType()),
        BronzeTableFixture.rowType(),
        FlinkSchemaUtil.convert(silverSchema),
        SilverBehaviorTopologyTest.SETTINGS,
        TableLoader.fromHadoopTable(silver.location()),
        DlqSink.create(
            new KafkaSettings("kafka:9093", "streaming", "secret"), "commerce.behavior.dlq.v1"));

    assertThat(OperatorUids.of(env)).containsExactlyInAnyOrderElementsOf(UIDS);
  }
}
