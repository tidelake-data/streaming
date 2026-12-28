package io.tidelake.streaming.bronzebehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.bronzebehavior.function.DecodeFunction;
import io.tidelake.streaming.bronzebehavior.rule.BronzeSchema;
import io.tidelake.streaming.connectors.DlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.connectors.KafkaSettings;
import io.tidelake.streaming.connectors.OperatorUids;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ContractFixtures;
import io.tidelake.streaming.serialization.InMemorySchemas;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 잡을 띄우지 않고 그래프만 만들어 연산자의 uid를 본다. */
class BronzeBehaviorUidTest {
  private static final String DLQ_TOPIC = "commerce.behavior.dlq.v1";

  // 배포된 잡의 체크포인트가 이 값에 묶인다. 이미 있는 값을 바꾸거나 지우면 last-state 배포가 실패한다.
  private static final List<String> UIDS =
      List.of(
          "kafka-behavior-source",
          "bronze-behavior-decode",
          "bronze-behavior-dlq",
          "Sink Committer: bronze-behavior-dlq",
          "bronze-behavior-sink-writer",
          "bronze-behavior-sink-committer",
          "bronze-behavior-sink-dummysink");

  @TempDir Path warehouse;

  @Test
  @DisplayName("모든 연산자에 uid가 있고 그 목록이 고정 목록과 같다")
  void everyOperatorKeepsItsFixedUid() throws Exception {
    Schema tableSchema = BronzeSchema.tableSchema(ContractFixtures.schema());
    String location;
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
      IcebergTables.ensure(
          catalog,
          BronzeBehaviorTopology.TABLE,
          tableSchema,
          BronzeSchema.partitionSpec(tableSchema));
      location = catalog.loadTable(BronzeBehaviorTopology.TABLE).location();
    }
    StreamExecutionEnvironment env = OperatorUids.environment();
    BronzeBehaviorTopology.build(
        // source는 진입점이 만든다. 같은 uid를 준 가짜 source로 대신한다.
        env.fromData(
                List.of(RawMessage.toRow(null, new byte[0], 0, 0L, Instant.EPOCH)),
                InternalTypeInfo.of(RawMessage.ROW_TYPE))
            .uid("kafka-behavior-source"),
        new DecodeFunction(
            InMemorySchemas.factory(),
            ContractFixtures.schema(),
            FlinkSchemaUtil.convert(tableSchema),
            new DecodeFunction.Route(
                "commerce.behavior.v1", DLQ_TOPIC, BronzeBehaviorTopology.JOB)),
        TableLoader.fromHadoopTable(location),
        DlqSink.create(new KafkaSettings("kafka:9093", "streaming", "secret"), DLQ_TOPIC),
        1);

    assertThat(OperatorUids.of(env)).containsExactlyInAnyOrderElementsOf(UIDS);
  }
}
