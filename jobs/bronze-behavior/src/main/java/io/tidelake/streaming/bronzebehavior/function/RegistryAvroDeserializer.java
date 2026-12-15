package io.tidelake.streaming.bronzebehavior.function;

import io.tidelake.streaming.bronzebehavior.model.KafkaPosition;
import io.tidelake.streaming.bronzebehavior.rule.BronzeRecordMapper;
import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Kafka 메시지를 스키마 레지스트리의 스키마로 읽어 bronze의 행으로 만든다. 읽은 값의 변환은 {@link BronzeRecordMapper}가 한다. 여기에는 판정
 * 로직을 두지 않는다.
 *
 * <p>읽지 못하는 메시지는 예외로 잡을 멈춘다. 격리는 4단계에서 넣는다.
 */
public final class RegistryAvroDeserializer implements KafkaRecordDeserializationSchema<RowData> {
  private static final long serialVersionUID = 1L;

  private final String readerSchemaJson;
  private final String registryUrl;
  private final HashMap<String, String> registryConfig;
  private final RowType rowType;
  // 레지스트리 클라이언트는 직렬화할 수 없다. 작업 노드에서 open() 때 만든다.
  private transient DeserializationSchema<GenericRecord> avro;

  public RegistryAvroDeserializer(
      Schema readerSchema,
      String registryUrl,
      Map<String, String> registryConfig,
      RowType rowType) {
    this.readerSchemaJson = readerSchema.toString();
    this.registryUrl = registryUrl;
    this.registryConfig = new HashMap<>(registryConfig);
    this.rowType = rowType;
  }

  @Override
  public void open(DeserializationSchema.InitializationContext context) throws Exception {
    Schema readerSchema = new Schema.Parser().parse(readerSchemaJson);
    avro =
        ConfluentRegistryAvroDeserializationSchema.forGeneric(
            readerSchema, registryUrl, registryConfig);
    avro.open(context);
  }

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> message, Collector<RowData> out)
      throws IOException {
    GenericRecord event = avro.deserialize(message.value());
    KafkaPosition position =
        new KafkaPosition(
            message.partition(), message.offset(), Instant.ofEpochMilli(message.timestamp()));
    out.collect(RowDataConverter.toRowData(BronzeRecordMapper.toValues(event, position)));
  }

  @Override
  public TypeInformation<RowData> getProducedType() {
    return InternalTypeInfo.of(rowType);
  }
}
