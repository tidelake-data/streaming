package io.tidelake.streaming.cdctables;

import io.tidelake.streaming.cdctables.function.DecodeFunction;
import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.connectors.DlqSink;
import io.tidelake.streaming.connectors.RawMessageDeserializer;
import io.tidelake.streaming.serialization.ContractSources;
import io.tidelake.streaming.serialization.RegistrySchemas;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** 진입점. 설정을 읽고 원천 테이블마다 source, 토폴로지, sink를 연결해 실행한다. */
public final class CdcTablesMain {
  private CdcTablesMain() {}

  public static void main(String[] args) throws Exception {
    CdcTablesConfig config = CdcTablesConfig.fromEnv(System.getenv());
    CatalogLoader catalogLoader = config.catalog().loader();
    Catalog catalog = catalogLoader.loadCatalog();

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). bronze와 silver에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.checkpointInterval().toMillis());

    CdcTablesConfig.Registry registry = config.registry();
    DecodeFunction.DlqRoute route =
        new DecodeFunction.DlqRoute(config.dlqTopic(), CdcTablesTopology.JOB);
    List<DataStream<byte[]>> quarantined = new ArrayList<>();
    for (String name : config.sources()) {
      // 테이블의 이름, 토픽, 기본 키, 컬럼은 빌드 때 실은 계약에서 읽는다. 여기에 적지 않는다.
      CdcTable table = CdcTable.of(ContractSources.source(name));
      CdcTablesTopology.Schemas schemas = CdcTablesTopology.prepare(catalog, table);

      KafkaSource<RowData> source =
          KafkaSource.<RowData>builder()
              .setBootstrapServers(config.kafka().bootstrapServers())
              .setTopics(table.topic())
              .setGroupId(config.groupId())
              // 처음에는 토픽의 처음부터(커넥터가 처음 읽은 기존 행부터), 그 뒤에는 체크포인트의 오프셋부터 읽는다.
              .setStartingOffsets(startingOffsets())
              .setProperties(config.kafka().clientProperties())
              .setDeserializer(new RawMessageDeserializer())
              .build();
      DataStream<RowData> messages =
          env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-" + table.table())
              .uid(CdcTablesTopology.uid(table, "source"));

      RowType silverType = FlinkSchemaUtil.convert(schemas.silver());
      quarantined.add(
          CdcTablesTopology.build(
              table,
              messages,
              new DecodeFunction(
                  RegistrySchemas.factory(registry.url(), registry.user(), registry.password()),
                  table,
                  FlinkSchemaUtil.convert(schemas.bronze()),
                  silverType,
                  route),
              silverType,
              TableLoader.fromCatalog(catalogLoader, table.bronzeIdentifier()),
              TableLoader.fromCatalog(catalogLoader, table.silverIdentifier())));
    }
    CdcTablesTopology.quarantine(quarantined, DlqSink.create(config.kafka(), config.dlqTopic()));
    env.execute(CdcTablesTopology.JOB);
  }

  // Kafka 4가 OffsetResetStrategy를 폐기 예정으로 표시했지만 커넥터 5.1.0에는 이 타입을 받는 메서드뿐이다.
  // 커넥터가 대체 메서드를 내면 바꾼다.
  @SuppressWarnings("deprecation")
  private static OffsetsInitializer startingOffsets() {
    return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
  }
}
