package io.tidelake.streaming.goldbehavior.function;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.rule.ProductActivity;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.metrics.util.InterceptingOperatorMetricGroup;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 연산자 테스트 하네스로 이벤트, 처리 시간, 워터마크를 직접 넣어 부분 합과 상태를 본다. */
class PartialSumFunctionTest {
  private static final Limits LIMITS =
      new Limits(
          Duration.ofMinutes(1),
          Duration.ofHours(1),
          Duration.ofMinutes(90),
          Duration.ofDays(1),
          Duration.ofMinutes(1));
  private static final ProductKey KEY = new ProductKey(NOON.toEpochMilli(), "p");
  // 구간 12:00의 끝(12:01) + 허용 기간 1시간 + 순서 어긋남 허용 1분.
  private static final long EXPIRY = Instant.parse("2026-12-15T13:02:00Z").toEpochMilli();

  private final InterceptingOperatorMetricGroup metrics = new InterceptingOperatorMetricGroup();
  private KeyedOneInputStreamOperatorTestHarness<
          Tuple2<ProductKey, Integer>, BehaviorEvent, Tuple2<ProductKey, ProductSum>>
      harness;

  private static SaltedKey<BehaviorEvent, ProductKey> saltedKey(int buckets) {
    return SaltedKey.byEventId(event -> ProductActivity.key(event, LIMITS.window()), buckets);
  }

  @BeforeEach
  void open() throws Exception {
    // 묶음을 하나로 두어 한 키의 부분 합을 본다.
    harness =
        Harnesses.open(
            new PartialSumFunction<>(
                ProductActivity::of,
                ProductActivity::merge,
                GoldTypes.PRODUCT_SUM,
                LIMITS,
                Duration.ofSeconds(1)),
            saltedKey(1),
            GoldTypes.salted(GoldTypes.PRODUCT_KEY),
            metrics);
    harness.setProcessingTime(0);
  }

  @AfterEach
  void close() throws Exception {
    harness.close();
  }

  private void process(BehaviorEvent event) throws Exception {
    harness.processElement(new StreamRecord<>(event));
  }

  @Test
  @DisplayName("[GOLD-R5] 부분 합은 워터마크 없이 처리 시간 1초 뒤에 한 번 나가고 상태가 비워진다")
  void flushesThePartialSumAfterTheInterval() throws Exception {
    process(view("p", "s1", NOON.plusSeconds(1)));
    process(view("p", "s2", NOON.plusSeconds(2)));
    process(click("p", "s1", NOON.plusSeconds(3)));

    harness.setProcessingTime(999);
    assertThat(harness.extractOutputValues()).isEmpty();
    harness.setProcessingTime(1_000);

    assertThat(harness.extractOutputValues())
        .containsExactly(Tuple2.of(KEY, new ProductSum(2, 1, 0, 0, 0, 0, 3)));
    assertThat(harness.numKeyedStateEntries()).isZero();
    assertThat(harness.numEventTimeTimers()).isZero();
    assertThat(harness.numProcessingTimeTimers()).isZero();
  }

  @Test
  @DisplayName("[GOLD-R5] 내보낸 뒤에 온 이벤트는 앞의 것과 겹치지 않는 새 부분 합으로 나간다")
  void eventsAfterAFlushStartANewPartialSum() throws Exception {
    process(view("p", "s1", NOON.plusSeconds(1)));
    harness.setProcessingTime(1_000);

    harness.setProcessingTime(1_500);
    process(click("p", "s1", NOON.plusSeconds(2)));
    harness.setProcessingTime(2_500);

    assertThat(harness.extractOutputValues())
        .containsExactly(
            Tuple2.of(KEY, new ProductSum(1, 0, 0, 0, 0, 0, 1)),
            Tuple2.of(KEY, new ProductSum(0, 1, 0, 0, 0, 0, 1)));
  }

  @Test
  @DisplayName("[GOLD-R8] 워터마크가 구간의 끝 + 허용 기간 + 순서 어긋남 허용에 닿으면 모으던 부분 합을 내보내고 상태가 없다")
  void flushesAndClearsWhenTheWindowExpires() throws Exception {
    process(view("p", "s1", NOON.plusSeconds(1)));
    process(view("p", "s2", NOON.plusSeconds(2)));

    harness.processWatermark(new Watermark(EXPIRY));

    assertThat(harness.extractOutputValues())
        .containsExactly(Tuple2.of(KEY, new ProductSum(2, 0, 0, 0, 0, 0, 2)));
    assertThat(harness.numKeyedStateEntries()).isZero();
    assertThat(harness.numEventTimeTimers()).isZero();
    // 남은 처리 시간 타이머가 울려도 같은 값을 다시 내보내지 않는다.
    harness.setProcessingTime(1_000);
    assertThat(harness.extractOutputValues()).hasSize(1);
  }

  @Test
  @DisplayName("[GOLD-R8] 상태가 지워진 구간의 이벤트는 반영하지 않고 지표로 센다")
  void dropsAndCountsEventsOfAnExpiredWindow() throws Exception {
    harness.processWatermark(new Watermark(EXPIRY));

    process(view("p", "s1", NOON.plusSeconds(1)));
    harness.setProcessingTime(1_000);

    assertThat(harness.extractOutputValues()).isEmpty();
    assertThat(harness.numKeyedStateEntries()).isZero();
    assertThat(Harnesses.count(metrics, "expired")).isEqualTo(1);
  }

  @Test
  @DisplayName("[GOLD-R8] 워터마크가 그 시각 바로 앞이면 구간의 이벤트를 받는다")
  void acceptsEventsUntilTheWindowExpires() throws Exception {
    harness.processWatermark(new Watermark(EXPIRY - 1));

    process(view("p", "s1", NOON.plusSeconds(1)));
    harness.setProcessingTime(1_000);

    assertThat(harness.extractOutputValues())
        .containsExactly(Tuple2.of(KEY, new ProductSum(1, 0, 0, 0, 0, 0, 1)));
    assertThat(Harnesses.count(metrics, "expired")).isZero();
  }

  @Test
  @DisplayName("[GOLD-R9] 상품 하나의 이벤트 1,000건은 분산 번호 16개로 나뉜 키를 가진다")
  void oneProductIsSpreadOverSaltedKeys() {
    SaltedKey<BehaviorEvent, ProductKey> salted = saltedKey(16);
    Set<Tuple2<ProductKey, Integer>> keys = new HashSet<>();
    for (int i = 0; i < 1_000; i++) {
      keys.add(salted.getKey(view("p", "s", NOON.plusSeconds(i % 60))));
    }

    assertThat(keys).hasSize(16).allSatisfy(key -> assertThat(key.f0).isEqualTo(KEY));
  }
}
