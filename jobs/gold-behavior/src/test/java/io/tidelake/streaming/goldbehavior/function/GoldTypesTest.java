package io.tidelake.streaming.goldbehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.model.OrderChange;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.model.Units;
import java.util.List;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

/** 연산자 사이를 흐르는 값이 Kryo가 아니라 Flink의 필드 단위 직렬화로 다뤄지는지 본다. */
class GoldTypesTest {
  private static <T> T roundTrip(TypeInformation<T> type, T value) throws Exception {
    // 일반 타입을 금지한 설정에서도 직렬화기가 만들어져야 한다.
    SerializerConfigImpl config = new SerializerConfigImpl();
    config.setGenericTypes(false);
    TypeSerializer<T> serializer = type.createSerializer(config);
    DataOutputSerializer out = new DataOutputSerializer(64);
    serializer.serialize(value, out);
    return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
  }

  @Test
  void valuesAreSerializedFieldByField() {
    assertThat(
            List.of(
                GoldTypes.EVENT,
                GoldTypes.COUNT_KEY,
                GoldTypes.PRODUCT_KEY,
                GoldTypes.PRODUCT_SUM,
                GoldTypes.SESSION_SUMMARY,
                GoldTypes.FACT,
                GoldTypes.UNITS,
                GoldTypes.PRODUCT_VERSION,
                GoldTypes.KEYED_VERSION,
                GoldTypes.ORDER_STATE,
                GoldTypes.ATTRIBUTION,
                GoldTypes.CATEGORY_KEY,
                GoldTypes.CATEGORY_SUM))
        .allSatisfy(type -> assertThat(type).isInstanceOf(PojoTypeInfo.class));
  }

  @Test
  void valuesWithMissingFieldsSurviveSerialization() throws Exception {
    BehaviorEvent event = new BehaviorEvent("e", "VIEW", "WEB", null, null, "s", 1L, 2L);
    SessionSummary summary = new SessionSummary(3, 10L, 20L, 10L, null, null);

    assertThat(roundTrip(GoldTypes.EVENT, event)).isEqualTo(event);
    assertThat(roundTrip(GoldTypes.SESSION_SUMMARY, summary)).isEqualTo(summary);
  }

  @Test
  void saltedAndKeyedValuesSurviveSerialization() throws Exception {
    CountKey key = new CountKey(60_000L, "VIEW", "IOS");

    assertThat(roundTrip(GoldTypes.salted(GoldTypes.COUNT_KEY), Tuple2.of(key, 7)))
        .isEqualTo(Tuple2.of(key, 7));
    assertThat(
            roundTrip(
                GoldTypes.keyed(GoldTypes.SESSION_SUMMARY, GoldTypes.COUNT_KEY),
                Tuple2.of(new SessionSummary(1, 1L, 1L, null, 1L, null), key)))
        .isEqualTo(Tuple2.of(new SessionSummary(1, 1L, 1L, null, 1L, null), key));
  }

  @Test
  void factsWithAMissingSideSurviveSerialization() throws Exception {
    Fact event = new Fact("p", 3, 10L, new Units(1, 0, 0, 0, 1, 0, 0), null);
    Fact order = new Fact("p", 1, 10L, null, new OrderChange("o", 5L, true, 100L));
    KeyedVersion version = new KeyedVersion("p", 2, new ProductVersion(9L, 10L, "A", 1000L));

    assertThat(roundTrip(GoldTypes.FACT, event)).isEqualTo(event);
    assertThat(roundTrip(GoldTypes.FACT, order)).isEqualTo(order);
    assertThat(roundTrip(GoldTypes.KEYED_VERSION, version)).isEqualTo(version);
  }
}
