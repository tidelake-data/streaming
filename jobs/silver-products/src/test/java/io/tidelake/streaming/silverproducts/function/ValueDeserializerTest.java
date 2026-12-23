package io.tidelake.streaming.silverproducts.function;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class ValueDeserializerTest {
  private static List<byte[]> deserialize(byte[] value) {
    List<byte[]> out = new ArrayList<>();
    new ValueDeserializer()
        .deserialize(
            new ConsumerRecord<>("commerce.cdc.products.v1", 0, 7L, new byte[] {1}, value),
            new Collector<>() {
              @Override
              public void collect(byte[] record) {
                out.add(record);
              }

              @Override
              public void close() {}
            });
    return out;
  }

  @Test
  void passesTheValueThrough() {
    assertThat(deserialize(new byte[] {0, 1, 2})).containsExactly(new byte[] {0, 1, 2});
  }

  @Test
  void dropsMessagesWithoutAValue() {
    assertThat(deserialize(null)).isEmpty();
  }

  @Test
  void producesBytes() {
    assertThat(new ValueDeserializer().getProducedType())
        .isEqualTo(PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
  }
}
