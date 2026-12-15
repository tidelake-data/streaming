package io.tidelake.streaming.bronzebehavior;

import io.tidelake.streaming.bronzebehavior.function.RegistryAvroDeserializer;
import io.tidelake.streaming.bronzebehavior.rule.BronzeSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.hadoop.conf.Configuration;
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
    org.apache.avro.Schema contract = ContractSchema.load();
    Schema tableSchema = BronzeSchema.tableSchema(contract);

    CatalogLoader catalogLoader =
        CatalogLoader.rest("lakehouse", new Configuration(), config.catalogProperties());
    BronzeBehaviorTable.ensure(
        catalogLoader.loadCatalog(),
        BronzeBehaviorTable.IDENTIFIER,
        tableSchema,
        BronzeSchema.partitionSpec(tableSchema));

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). bronze에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.checkpointInterval().toMillis());

    BronzeBehaviorConfig.Kafka kafka = config.kafka();
    KafkaSource<RowData> source =
        KafkaSource.<RowData>builder()
            .setBootstrapServers(kafka.bootstrapServers())
            .setTopics(kafka.topic())
            .setGroupId(kafka.groupId())
            // 처음에는 토픽의 처음부터, 그 뒤에는 체크포인트의 오프셋부터 읽는다.
            .setStartingOffsets(startingOffsets())
            .setProperties(kafka.clientProperties())
            .setDeserializer(
                new RegistryAvroDeserializer(
                    contract,
                    config.registry().url(),
                    config.registry().clientConfig(),
                    FlinkSchemaUtil.convert(tableSchema)))
            .build();

    // 3단계는 값을 그대로 쌓기만 한다. 이벤트 시간 처리는 4단계에서 넣는다.
    DataStream<RowData> events =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-behavior")
            .uid("kafka-behavior-source");

    BronzeBehaviorTopology.build(
        events, TableLoader.fromCatalog(catalogLoader, BronzeBehaviorTable.IDENTIFIER), 1);
    env.execute("bronze-behavior");
  }

  // Kafka 4가 OffsetResetStrategy를 폐기 예정으로 표시했지만 커넥터 5.1.0에는 이 타입을 받는 메서드뿐이다.
  // 커넥터가 대체 메서드를 내면 바꾼다.
  @SuppressWarnings("deprecation")
  private static OffsetsInitializer startingOffsets() {
    return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
  }
}
