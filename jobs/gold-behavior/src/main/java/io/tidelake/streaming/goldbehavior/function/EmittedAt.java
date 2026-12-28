package io.tidelake.streaming.goldbehavior.function;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.function.SerializableSupplier;

/**
 * 내보내는 행에 내보낸 처리 시각을 찍는다(ENRICHOPS-R1).
 *
 * <p>값이 줄어든 행도 나중에 낸 행이 이기도록 ClickHouse 사본이 이 시각을 버전으로 쓴다. 같은 행이 Iceberg와 ClickHouse로 가도록 내보내기 바로
 * 뒤의 한 연산자에서 찍는다. 다시 시작한 뒤 다시 낸 행은 시각이 더 커서 죽기 전에 나간 행을 이긴다.
 */
public final class EmittedAt<K, A> implements MapFunction<Tuple2<K, A>, Tuple3<K, A, Long>> {
  private static final long serialVersionUID = 1L;

  private final SerializableSupplier<Long> clock;

  /**
   * @param clock 지금의 처리 시각(UTC 밀리초)
   */
  public EmittedAt(SerializableSupplier<Long> clock) {
    this.clock = clock;
  }

  @Override
  public Tuple3<K, A, Long> map(Tuple2<K, A> value) {
    return Tuple3.of(value.f0, value.f1, clock.get());
  }
}
