package io.tidelake.streaming.bronzebehavior;

import io.tidelake.streaming.bronzebehavior.function.DecodeFunction;
import io.tidelake.streaming.bronzebehavior.function.RawMessageDeserializer;
import io.tidelake.streaming.bronzebehavior.rule.BronzeSchema;
import io.tidelake.streaming.connectors.DlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.RegistrySchemas;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** 진입점. 설정을 읽고 source, 토폴로지, sink를 연결해 실행한다. */
public final class BronzeBehaviorMain {
  private BronzeBehaviorMain() {}

  public static void main(String[] args) throws Exception {
    BronzeBehaviorConfig config = BronzeBehaviorConfig.fromEnv(System.getenv());
    org.apache.avro.Schema contract = ContractSchemas.userBehaviorEvent();
    Schema tableSchema = BronzeSchema.tableSchema(contract);

    CatalogLoader catalogLoader = config.catalog().loader();
    IcebergTables.ensure(
        catalogLoader.loadCatalog(),
        BronzeBehaviorTopology.TABLE,
        tableSchema,
        BronzeSchema.partitionSpec(tableSchema));

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). bronze에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.checkpointInterval().toMillis());

    BronzeBehaviorConfig.Topics topics = config.topics();
    KafkaSource<RowData> source =
        KafkaSource.<RowData>builder()
            .setBootstrapServers(config.kafka().bootstrapServers())
            .setTopics(topics.source())
            .setGroupId(topics.groupId())
            // 처음에는 토픽의 처음부터, 그 뒤에는 체크포인트의 오프셋부터 읽는다.
            .setStartingOffsets(startingOffsets())
            .setProperties(config.kafka().clientProperties())
            .setDeserializer(new RawMessageDeserializer())
            .build();

    // bronze는 값을 그대로 쌓기만 한다. 이벤트 시간 처리는 silver 잡이 한다.
    DataStream<RowData> messages =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-behavior")
            .uid("kafka-behavior-source");

    BronzeBehaviorConfig.Registry registry = config.registry();
    DecodeFunction decode =
        new DecodeFunction(
            RegistrySchemas.factory(registry.url(), registry.user(), registry.password()),
            contract,
            FlinkSchemaUtil.convert(tableSchema),
            new DecodeFunction.Route(topics.source(), topics.dlq(), BronzeBehaviorTopology.JOB));
    BronzeBehaviorTopology.build(
        messages,
        decode,
        TableLoader.fromCatalog(catalogLoader, BronzeBehaviorTopology.TABLE),
        DlqSink.create(config.kafka(), topics.dlq()),
        1);
    env.execute(BronzeBehaviorTopology.JOB);
  }

  // Kafka 4가 OffsetResetStrategy를 폐기 예정으로 표시했지만 커넥터 5.1.0에는 이 타입을 받는 메서드뿐이다.
  // 커넥터가 대체 메서드를 내면 바꾼다.
  @SuppressWarnings("deprecation")
  private static OffsetsInitializer startingOffsets() {
    return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
  }
}
