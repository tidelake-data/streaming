package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.rule.Skew;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.function.SerializableFunction;

/**
 * 집계의 키에 분산 번호를 붙인 키. 1차 집계를 이 키로 묶는다.
 *
 * <p>쏠림 대응(GOLD-R9): 상품 하나가 이벤트의 절반을 차지해도 번호가 달라 여러 병렬 작업으로 나뉜다.
 */
public final class SaltedKey<K> implements KeySelector<BehaviorEvent, Tuple2<K, Integer>> {
  private static final long serialVersionUID = 1L;

  private final SerializableFunction<BehaviorEvent, K> key;
  private final int buckets;

  public SaltedKey(SerializableFunction<BehaviorEvent, K> key, int buckets) {
    this.key = key;
    this.buckets = buckets;
  }

  @Override
  public Tuple2<K, Integer> getKey(BehaviorEvent event) {
    return Tuple2.of(key.apply(event), Skew.bucketOf(event.eventId(), buckets));
  }
}
