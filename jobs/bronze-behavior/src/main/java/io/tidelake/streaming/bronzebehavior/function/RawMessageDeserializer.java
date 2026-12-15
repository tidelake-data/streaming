package io.tidelake.streaming.bronzebehavior.function;

import java.time.Instant;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Kafka 메시지를 해독하지 않고 위치와 함께 그대로 넘긴다. 해독은 {@link DecodeFunction}이 한다. */
public final class RawMessageDeserializer implements KafkaRecordDeserializationSchema<RowData> {
  private static final long serialVersionUID = 1L;

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> message, Collector<RowData> out) {
    out.collect(
        RawMessage.toRow(
            message.key(),
            message.value(),
            message.partition(),
            message.offset(),
            Instant.ofEpochMilli(message.timestamp())));
  }

  @Override
  public TypeInformation<RowData> getProducedType() {
    return InternalTypeInfo.of(RawMessage.ROW_TYPE);
  }
}
