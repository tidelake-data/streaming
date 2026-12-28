package io.tidelake.streaming.goldbehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ReplicateVersionsTest {
  @Test
  @DisplayName("[ENRICHOPS-R2] 판은 분산 번호마다 하나씩, 모든 번호로 복제된다")
  void sendsTheVersionToEveryBucket() {
    ProductVersion version = new ProductVersion(9, 10, "A", 1000);
    List<KeyedVersion> out = new ArrayList<>();

    new ReplicateVersions(3)
        .flatMap(
            Tuple2.of("p1", version),
            new Collector<>() {
              @Override
              public void collect(KeyedVersion record) {
                out.add(record);
              }

              @Override
              public void close() {
                // 모을 뿐이다.
              }
            });

    assertThat(out)
        .containsExactly(
            new KeyedVersion("p1", 0, version),
            new KeyedVersion("p1", 1, version),
            new KeyedVersion("p1", 2, version));
  }
}
