package io.tidelake.streaming.goldbehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EmittedAtTest {
  private static final AtomicLong NOW = new AtomicLong();

  @Test
  @DisplayName("[ENRICHOPS-R1] 내보내는 행마다 그때의 처리 시각을 찍어 나중에 낸 행의 버전이 더 크다")
  void stampsTheProcessingTime() {
    EmittedAt<String, Long> stamp = new EmittedAt<>(NOW::get);

    NOW.set(1_000L);
    Tuple3<String, Long, Long> first = stamp.map(Tuple2.of("k", 5L));
    NOW.set(2_000L);
    Tuple3<String, Long, Long> second = stamp.map(Tuple2.of("k", 3L));

    assertThat(first).isEqualTo(Tuple3.of("k", 5L, 1_000L));
    assertThat(second).isEqualTo(Tuple3.of("k", 3L, 2_000L));
  }
}
