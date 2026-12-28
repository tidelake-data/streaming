package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.rule.Skew;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.function.SerializableFunction;

/**
 * 집계의 키에 분산 번호를 붙인 키. 1차 집계를 이 키로 묶는다.
 *
 * <p>쏠림 대응(GOLD-R9, ENRICHOPS-R2): 상품 하나가 이벤트의 절반을 차지해도 번호가 달라 여러 병렬 작업으로 나뉜다.
 */
public final class SaltedKey<I, K> implements KeySelector<I, Tuple2<K, Integer>> {
  private static final long serialVersionUID = 1L;

  private final SerializableFunction<I, K> key;
  private final SerializableFunction<I, Integer> bucket;

  /**
   * @param key 입력의 원래 키
   * @param bucket 입력의 분산 번호
   */
  public SaltedKey(SerializableFunction<I, K> key, SerializableFunction<I, Integer> bucket) {
    this.key = key;
    this.bucket = bucket;
  }

  /** 분산 번호를 event_id에서 만드는 이벤트의 키. */
  public static <K> SaltedKey<BehaviorEvent, K> byEventId(
      SerializableFunction<BehaviorEvent, K> key, int buckets) {
    return new SaltedKey<>(key, event -> Skew.bucketOf(event.eventId(), buckets));
  }

  @Override
  public Tuple2<K, Integer> getKey(I input) {
    return Tuple2.of(key.apply(input), bucket.apply(input));
  }
}
