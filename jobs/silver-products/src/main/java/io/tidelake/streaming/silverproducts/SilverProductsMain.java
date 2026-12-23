package io.tidelake.streaming.silverproducts;

import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.RegistrySchemas;
import io.tidelake.streaming.silverproducts.function.DecodeFunction;
import io.tidelake.streaming.silverproducts.function.ValueDeserializer;
import io.tidelake.streaming.silverproducts.rule.ProductSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** 진입점. 설정을 읽고 source, 토폴로지, sink를 연결해 실행한다. */
public final class SilverProductsMain {
  private SilverProductsMain() {}

  public static void main(String[] args) throws Exception {
    SilverProductsConfig config = SilverProductsConfig.fromEnv(System.getenv());
    org.apache.avro.Schema contract = ContractSchemas.productChange();
    Schema tableSchema = ProductSchema.tableSchema(contract);
    RowType rowType = FlinkSchemaUtil.convert(tableSchema);

    CatalogLoader catalogLoader = config.catalog().loader();
    IcebergTables.ensure(
        catalogLoader.loadCatalog(),
        SilverProductsTopology.TABLE,
        tableSchema,
        ProductSchema.partitionSpec());

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // 정확히 한 번(기본 방식). silver에 보이기까지의 지연이 이 간격이다.
    env.enableCheckpointing(config.checkpointInterval().toMillis());

    KafkaSource<byte[]> source =
        KafkaSource.<byte[]>builder()
            .setBootstrapServers(config.kafka().bootstrapServers())
            .setTopics(config.source().topic())
            .setGroupId(config.source().groupId())
            // 처음에는 토픽의 처음부터(커넥터가 처음 읽은 기존 행부터), 그 뒤에는 체크포인트의 오프셋부터 읽는다.
            .setStartingOffsets(startingOffsets())
            .setProperties(config.kafka().clientProperties())
            .setDeserializer(new ValueDeserializer())
            .build();
    DataStream<byte[]> values =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-products")
            .uid("kafka-products-source");

    SilverProductsConfig.Registry registry = config.registry();
    SilverProductsTopology.build(
        values,
        new DecodeFunction(
            RegistrySchemas.factory(registry.url(), registry.user(), registry.password()),
            contract,
            rowType),
        rowType,
        TableLoader.fromCatalog(catalogLoader, SilverProductsTopology.TABLE));
    env.execute(SilverProductsTopology.JOB);
  }

  // Kafka 4가 OffsetResetStrategy를 폐기 예정으로 표시했지만 커넥터 5.1.0에는 이 타입을 받는 메서드뿐이다.
  // 커넥터가 대체 메서드를 내면 바꾼다.
  @SuppressWarnings("deprecation")
  private static OffsetsInitializer startingOffsets() {
    return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
  }
}
