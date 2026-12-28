package io.tidelake.streaming.cdctables;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.cdctables.function.DecodeFunction;
import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.connectors.DlqSink;
import io.tidelake.streaming.connectors.KafkaSettings;
import io.tidelake.streaming.connectors.OperatorUids;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ContractSources;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 잡을 띄우지 않고 그래프만 만들어 연산자의 uid를 본다. */
class CdcTablesUidTest {
  // 배포 설정(CDC_SOURCES)과 같은 원천 테이블 셋.
  private static final List<String> SOURCES =
      List.of("commerce.public.products", "commerce.public.customers", "commerce.public.orders");

  // 배포된 잡의 체크포인트가 이 값에 묶인다. 이미 있는 값을 바꾸거나 지우면 last-state 배포가 실패한다.
  private static final List<String> UIDS =
      List.of(
          "cdc-products-source",
          "cdc-products-decode",
          "cdc-products-bronze-sink-writer",
          "cdc-products-bronze-sink-committer",
          "cdc-products-bronze-sink-dummysink",
          "cdc-products-latest",
          "cdc-products-silver-sink-writer",
          "cdc-products-silver-sink-committer",
          "cdc-products-silver-sink-dummysink",
          "cdc-customers-source",
          "cdc-customers-decode",
          "cdc-customers-bronze-sink-writer",
          "cdc-customers-bronze-sink-committer",
          "cdc-customers-bronze-sink-dummysink",
          "cdc-customers-latest",
          "cdc-customers-silver-sink-writer",
          "cdc-customers-silver-sink-committer",
          "cdc-customers-silver-sink-dummysink",
          "cdc-orders-source",
          "cdc-orders-decode",
          "cdc-orders-bronze-sink-writer",
          "cdc-orders-bronze-sink-committer",
          "cdc-orders-bronze-sink-dummysink",
          "cdc-orders-latest",
          "cdc-orders-silver-sink-writer",
          "cdc-orders-silver-sink-committer",
          "cdc-orders-silver-sink-dummysink",
          "cdc-dlq",
          "Sink Committer: cdc-dlq");

  @TempDir Path warehouse;

  /** 진입점과 같이 원천 테이블 하나의 가지를 붙이고 격리 스트림을 돌려준다. source는 같은 uid의 가짜다. */
  private static DataStream<byte[]> branch(
      StreamExecutionEnvironment env, HadoopCatalog catalog, CdcTable table) {
    CdcTablesTopology.Schemas schemas = CdcTablesTopology.prepare(catalog, table);
    RowType silverType = FlinkSchemaUtil.convert(schemas.silver());
    DataStream<RowData> messages =
        env.fromData(
                List.of(Changes.message(Changes.product("p1", "c", 1L, 1L), 0, 0L)),
                InternalTypeInfo.of(RawMessage.ROW_TYPE))
            .uid(CdcTablesTopology.uid(table, "source"));
    return CdcTablesTopology.build(
        table,
        messages,
        new DecodeFunction(
            CdcSchemas.factory(),
            table,
            FlinkSchemaUtil.convert(schemas.bronze()),
            silverType,
            new DecodeFunction.DlqRoute(CdcSchemas.DLQ_TOPIC, CdcTablesTopology.JOB)),
        silverType,
        TableLoader.fromHadoopTable(catalog.loadTable(table.bronzeIdentifier()).location()),
        TableLoader.fromHadoopTable(catalog.loadTable(table.silverIdentifier()).location()));
  }

  @Test
  @DisplayName("모든 연산자에 uid가 있고 그 목록이 고정 목록과 같다")
  void everyOperatorKeepsItsFixedUid() throws Exception {
    StreamExecutionEnvironment env = OperatorUids.environment();
    List<DataStream<byte[]>> quarantined = new ArrayList<>();
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
      for (String source : SOURCES) {
        quarantined.add(branch(env, catalog, CdcTable.of(ContractSources.source(source))));
      }
    }
    CdcTablesTopology.quarantine(
        quarantined,
        DlqSink.create(
            new KafkaSettings("kafka:9093", "streaming", "secret"), CdcSchemas.DLQ_TOPIC));

    assertThat(OperatorUids.of(env)).containsExactlyInAnyOrderElementsOf(UIDS);
  }
}
