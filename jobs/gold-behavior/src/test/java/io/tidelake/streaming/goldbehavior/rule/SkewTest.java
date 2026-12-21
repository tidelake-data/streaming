package io.tidelake.streaming.goldbehavior.rule;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.UUID;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SkewTest {
  private static final int BUCKETS = 16;

  @Test
  @DisplayName("[GOLD-R9] 분산 번호는 0 이상 묶음 수 미만이고 같은 event_id는 언제나 같은 번호다")
  void bucketIsStableAndInRange() {
    for (int i = 0; i < 1_000; i++) {
      String eventId = "event-" + i;
      int bucket = Skew.bucketOf(eventId, BUCKETS);

      assertThat(bucket).isBetween(0, BUCKETS - 1);
      assertThat(Skew.bucketOf(eventId, BUCKETS)).isEqualTo(bucket);
    }
  }

  @Test
  @DisplayName("[GOLD-R9] 번호가 이어지는 event_id 10,000개가 16개 묶음에 평균의 0.8배에서 1.2배로 나뉜다")
  void sequentialIdsSpreadEvenly() {
    int[] sizes = new int[BUCKETS];
    for (int i = 0; i < 10_000; i++) {
      sizes[Skew.bucketOf(String.format("00000000-0000-4000-8000-%012d", i), BUCKETS)]++;
    }

    assertThat(Arrays.stream(sizes).boxed())
        .allSatisfy(size -> assertThat(size).isBetween(500, 750));
  }

  @Test
  @DisplayName("[GOLD-R9] 무작위 event_id 10,000개도 16개 묶음에 평균의 0.8배에서 1.2배로 나뉜다")
  void randomIdsSpreadEvenly() {
    java.util.Random random = new java.util.Random(7);
    int[] sizes = new int[BUCKETS];
    for (int i = 0; i < 10_000; i++) {
      String eventId = new UUID(random.nextLong(), random.nextLong()).toString();
      sizes[Skew.bucketOf(eventId, BUCKETS)]++;
    }

    assertThat(Arrays.stream(sizes).boxed())
        .allSatisfy(size -> assertThat(size).isBetween(500, 750));
  }
}
