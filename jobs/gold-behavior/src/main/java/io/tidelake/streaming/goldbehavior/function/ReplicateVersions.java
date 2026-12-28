package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

/**
 * 판을 분산 번호마다 하나씩 복제한다(ENRICHOPS-R2).
 *
 * <p>이벤트와 주문은 각자의 분산 번호로 결합 연산자의 여러 키에 나뉘므로, 판은 그 모든 키에 있어야 한다. 판은 이벤트보다 훨씬 적어(메인 레포 설계 014의 "쏠림")
 * 복제해도 입력이 크게 늘지 않는다.
 */
public final class ReplicateVersions
    implements FlatMapFunction<Tuple2<String, ProductVersion>, KeyedVersion> {
  private static final long serialVersionUID = 1L;

  private final int buckets;

  public ReplicateVersions(int buckets) {
    this.buckets = buckets;
  }

  @Override
  public void flatMap(Tuple2<String, ProductVersion> record, Collector<KeyedVersion> out) {
    for (int bucket = 0; bucket < buckets; bucket++) {
      out.collect(new KeyedVersion(record.f0, bucket, record.f1));
    }
  }
}
