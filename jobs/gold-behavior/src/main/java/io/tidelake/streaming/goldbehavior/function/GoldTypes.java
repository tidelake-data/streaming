package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;

/**
 * 연산자 사이를 흐르는 값과 상태의 타입 정보.
 *
 * <p>값은 record이고 Flink가 필드 단위로 직렬화한다. 일반 타입(Kryo)으로 떨어지면 안 된다(테스트가 지킨다).
 */
public final class GoldTypes {
  public static final TypeInformation<BehaviorEvent> EVENT =
      TypeInformation.of(BehaviorEvent.class);
  public static final TypeInformation<CountKey> COUNT_KEY = TypeInformation.of(CountKey.class);
  public static final TypeInformation<ProductKey> PRODUCT_KEY =
      TypeInformation.of(ProductKey.class);
  public static final TypeInformation<ProductSum> PRODUCT_SUM =
      TypeInformation.of(ProductSum.class);
  public static final TypeInformation<SessionSummary> SESSION_SUMMARY =
      TypeInformation.of(SessionSummary.class);

  private GoldTypes() {}

  /** 분산 번호를 붙인 키. */
  public static <K> TypeInformation<Tuple2<K, Integer>> salted(TypeInformation<K> key) {
    return Types.TUPLE(key, Types.INT);
  }

  /** 키와 그 키의 값. */
  public static <K, A> TypeInformation<Tuple2<K, A>> keyed(
      TypeInformation<K> key, TypeInformation<A> value) {
    return Types.TUPLE(key, value);
  }
}
