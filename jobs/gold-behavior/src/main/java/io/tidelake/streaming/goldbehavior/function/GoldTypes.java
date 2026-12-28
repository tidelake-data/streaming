package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.Attribution;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.model.OrderState;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.model.Units;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;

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
  public static final TypeInformation<Fact> FACT = TypeInformation.of(Fact.class);
  public static final TypeInformation<Units> UNITS = TypeInformation.of(Units.class);
  public static final TypeInformation<ProductVersion> PRODUCT_VERSION =
      TypeInformation.of(ProductVersion.class);
  public static final TypeInformation<KeyedVersion> KEYED_VERSION =
      TypeInformation.of(KeyedVersion.class);
  public static final TypeInformation<OrderState> ORDER_STATE =
      TypeInformation.of(OrderState.class);
  public static final TypeInformation<Attribution> ATTRIBUTION =
      TypeInformation.of(Attribution.class);
  public static final TypeInformation<CategoryKey> CATEGORY_KEY =
      TypeInformation.of(CategoryKey.class);
  public static final TypeInformation<CategorySum> CATEGORY_SUM =
      TypeInformation.of(CategorySum.class);

  /** 상품과 그 판. 분산 번호마다 복제하기 전이다. */
  public static final TypeInformation<Tuple2<String, ProductVersion>> PRODUCT_RECORD =
      Types.TUPLE(Types.STRING, PRODUCT_VERSION);

  /** 결합 연산자의 키: 상품과 분산 번호(ENRICHOPS-R2). */
  public static final TypeInformation<Tuple2<String, Integer>> JOIN_KEY =
      Types.TUPLE(Types.STRING, Types.INT);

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

  /** 키, 그 키의 값, 내보낸 시각(UTC 밀리초). */
  public static <K, A> TypeInformation<Tuple3<K, A, Long>> emitted(
      TypeInformation<K> key, TypeInformation<A> value) {
    return Types.TUPLE(key, value, Types.LONG);
  }
}
