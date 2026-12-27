package io.tidelake.streaming.goldbehavior.function;

import static io.tidelake.streaming.goldbehavior.Enrichments.CORRECTION;
import static io.tidelake.streaming.goldbehavior.Enrichments.LIMITS;
import static io.tidelake.streaming.goldbehavior.Enrichments.addToCart;
import static io.tidelake.streaming.goldbehavior.Enrichments.at;
import static io.tidelake.streaming.goldbehavior.Enrichments.millis;
import static io.tidelake.streaming.goldbehavior.Enrichments.version;
import static io.tidelake.streaming.goldbehavior.Enrichments.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.Attribution;
import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.model.OrderChange;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.Units;
import io.tidelake.streaming.goldbehavior.rule.CategoryActivity;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.metrics.util.InterceptingOperatorMetricGroup;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 결합 연산자에 이벤트·주문, 판, 워터마크를 직접 넣어 내는 몫과 상태를 본다. 키는 상품 p1, 분산 번호 0 하나다. */
class ProductJoinFunctionTest {
  private static final String PRODUCT = "p1";

  private final InterceptingOperatorMetricGroup metrics = new InterceptingOperatorMetricGroup();
  private KeyedTwoInputHarness<Tuple2<String, Integer>, Fact, KeyedVersion, Attribution> harness;

  @BeforeEach
  void open() throws Exception {
    harness =
        KeyedTwoInputHarness.open(
            new ProductJoinFunction(LIMITS, CORRECTION),
            fact -> Tuple2.of(fact.productId(), fact.bucket()),
            version -> Tuple2.of(version.productId(), version.bucket()),
            GoldTypes.JOIN_KEY,
            metrics);
    harness.markSecondInputIdle();
  }

  @AfterEach
  void close() throws Exception {
    harness.close();
  }

  private void event(long atUs, Units units) throws Exception {
    harness.processElement1(new Fact(PRODUCT, 0, atUs, units, null));
  }

  private void order(String orderId, long lsn, boolean counted, long amount, long atUs)
      throws Exception {
    harness.processElement1(
        new Fact(PRODUCT, 0, atUs, null, new OrderChange(orderId, lsn, counted, amount)));
  }

  private void arrive(ProductVersion version) throws Exception {
    harness.processElement2(new KeyedVersion(PRODUCT, 0, version));
  }

  /** 지금까지 나간 몫을 키마다 더한 값. 0뿐인 키는 뺀다. */
  private Map<CategoryKey, CategorySum> totals() {
    Map<CategoryKey, CategorySum> totals = new HashMap<>();
    for (Object output : harness.getOutput()) {
      if (output instanceof StreamRecord<?> record
          && record.getValue() instanceof Attribution attribution) {
        totals.merge(attribution.key(), attribution.sum(), CategoryActivity::merge);
      }
    }
    totals.values().removeIf(sum -> sum.equals(new CategorySum(0, 0, 0, 0, 0, 0, 0)));
    return totals;
  }

  private static CategoryKey key(long atUs, String category) {
    return new CategoryKey(millis(atUs) / 60_000 * 60_000, category);
  }

  private long count(String metric) {
    return Harnesses.count(metrics, metric);
  }

  @Test
  @DisplayName("[ENRICH-R4] 가격이 10:05에 1000에서 2000으로 바뀐 상품의 수량 2 담기는 10:04에 2000, 10:06에 4000이다")
  void addAmountUsesThePriceAtTheEventTime() throws Exception {
    arrive(version(5, at(10, 0), "A", 1000));
    arrive(version(9, at(10, 5), "A", 2000));

    event(at(10, 4), addToCart(2));
    event(at(10, 6), addToCart(2));

    assertThat(totals())
        .containsOnly(
            Map.entry(key(at(10, 4), "A"), new CategorySum(0, 0, 1, 2000, 1, 0, 0)),
            Map.entry(key(at(10, 6), "A"), new CategorySum(0, 0, 1, 4000, 1, 0, 0)));
  }

  @Test
  @DisplayName("[ENRICH-R6] 판이 이벤트보다 늦게 와도 먼저 온 것과 최종 값이 같고, 옛 카테고리의 건수가 줄어 새 카테고리로 간다")
  void aLateVersionMovesTheEventToTheNewCategory() throws Exception {
    arrive(version(5, at(10, 0), "A", 1000));
    event(at(10, 6), addToCart(2));
    Map<CategoryKey, CategorySum> beforeCorrection = totals();

    arrive(version(9, at(10, 5), "B", 2000));

    assertThat(beforeCorrection)
        .containsOnly(Map.entry(key(at(10, 6), "A"), new CategorySum(0, 0, 1, 2000, 1, 0, 0)));
    assertThat(totals())
        .containsOnly(Map.entry(key(at(10, 6), "B"), new CategorySum(0, 0, 1, 4000, 1, 0, 0)));
  }

  @Test
  @DisplayName("[ENRICH-R2] [ENRICH-R6] 판이 아직 없을 때 온 이벤트는 UNKNOWN으로 나갔다가 판이 오면 고쳐진다")
  void anEventBeforeAnyVersionIsCorrectedFromUnknown() throws Exception {
    event(at(10, 6), view());
    Map<CategoryKey, CategorySum> early = totals();

    arrive(version(9, at(10, 5), "B", 2000));
    // 이벤트보다 늦게 시작한 판은 그 이벤트를 바꾸지 않는다.
    arrive(version(12, at(10, 7), "C", 3000));

    assertThat(early)
        .containsOnly(
            Map.entry(
                key(at(10, 6), CategoryActivity.UNKNOWN), new CategorySum(1, 0, 0, 0, 1, 0, 0)));
    assertThat(totals())
        .containsOnly(Map.entry(key(at(10, 6), "B"), new CategorySum(1, 0, 0, 0, 1, 0, 0)));
  }

  @Test
  @DisplayName("[ENRICH-R6] 같은 lsn의 판이 다시 와도, lsn이 더 작은 판이 늦게 와도 값이 바뀌지 않는다")
  void duplicateOrOlderVersionsChangeNothing() throws Exception {
    arrive(version(9, at(10, 5), "B", 2000));
    event(at(10, 6), view());

    arrive(version(9, at(10, 5), "B", 2000));
    arrive(version(3, at(10, 5), "Z", 1));

    assertThat(totals())
        .containsOnly(Map.entry(key(at(10, 6), "B"), new CategorySum(1, 0, 0, 0, 1, 0, 0)));
  }

  @Test
  @DisplayName("[ENRICH-R5] [ENRICH-R6] 주문은 그 시각의 카테고리로 들고, 취소되면 빠지며, 판이 늦게 와도 주문이 옮겨 간다")
  void ordersFollowTheirRecordsAndTheVersionAtOrderTime() throws Exception {
    order("o1", 10, true, 30000, at(10, 6));
    order("o2", 11, true, 5000, at(10, 6));
    order("o2", 13, false, 5000, at(10, 6));
    // 다시 온 옛 레코드는 버린다.
    order("o2", 11, true, 5000, at(10, 6));

    arrive(version(9, at(10, 5), "B", 2000));

    assertThat(totals())
        .containsOnly(Map.entry(key(at(10, 6), "B"), new CategorySum(0, 0, 0, 0, 0, 1, 30000)));
  }

  @Test
  @DisplayName("[ENRICH-R7] 버퍼 기한이 지난 뒤 온 판은 그 이벤트를 고치지 않고 late_versions로 센다")
  void aVersionPastTheCorrectionPeriodIsCountedNotApplied() throws Exception {
    arrive(version(5, at(10, 0), "A", 1000));
    event(at(10, 6), view());
    // 10:06 + 보정 10분 + 순서 어긋남 1분 = 10:17.
    harness.processWatermark1(millis(at(10, 17)));

    arrive(version(9, at(10, 5), "B", 2000));

    assertThat(totals())
        .containsOnly(Map.entry(key(at(10, 6), "A"), new CategorySum(1, 0, 0, 0, 1, 0, 0)));
    assertThat(count("late_versions")).isEqualTo(1);
  }

  @Test
  @DisplayName("[ENRICH-R7] 보정 기간 안에 온 판은 늦은 판으로 세지 않는다")
  void aVersionWithinTheCorrectionPeriodIsNotLate() throws Exception {
    event(at(10, 6), view());
    // 판의 시작 10:05 + 보정 10분 + 순서 어긋남 1분 = 10:16보다 앞선다.
    harness.processWatermark1(millis(at(10, 16)) - 1);

    arrive(version(9, at(10, 5), "B", 2000));

    assertThat(totals())
        .containsOnly(Map.entry(key(at(10, 6), "B"), new CategorySum(1, 0, 0, 0, 1, 0, 0)));
    assertThat(count("late_versions")).isZero();
  }

  @Test
  @DisplayName("[ENRICH-R8] 구간의 기한이 지난 뒤 온 주문 레코드는 반영하지 않고 late_order_changes로 센다")
  void anOrderChangePastTheWindowDeadlineIsCountedNotApplied() throws Exception {
    order("o1", 10, true, 30000, at(10, 6));
    // 구간 10:06의 끝 10:07 + 허용 1시간 + 순서 어긋남 1분 = 11:08.
    harness.processWatermark1(millis(at(11, 8)));

    order("o1", 12, false, 30000, at(10, 6));

    assertThat(totals())
        .containsOnly(
            Map.entry(
                key(at(10, 6), CategoryActivity.UNKNOWN),
                new CategorySum(0, 0, 0, 0, 0, 1, 30000)));
    assertThat(count("late_order_changes")).isEqualTo(1);
  }

  @Test
  @DisplayName("[ENRICH-R9] 워터마크가 버퍼와 주문의 기한을 지나면 두 상태가 비고, 판은 하나만 남는다")
  void stateIsClearedAfterTheDeadlines() throws Exception {
    arrive(version(5, at(10, 0), "A", 1000));
    arrive(version(9, at(10, 5), "B", 2000));
    event(at(10, 6), view());
    order("o1", 10, true, 30000, at(10, 6));

    harness.processWatermark1(millis(at(10, 17)));
    long bufferAfterCorrection = harness.keysWithState("buffer");
    long ordersAfterCorrection = harness.keysWithState("orders");
    harness.processWatermark1(millis(at(12, 0)));

    assertThat(bufferAfterCorrection).isZero();
    assertThat(ordersAfterCorrection).isEqualTo(1);
    assertThat(harness.keysWithState("orders")).isZero();
    assertThat(harness.keysWithState("buffer")).isZero();
    // 줄인 뒤에도 그 뒤 시각의 판은 그대로 골라진다.
    event(at(12, 0), view());
    assertThat(totals()).containsKey(key(at(12, 0), "B"));
  }

  @Test
  @DisplayName("[ENRICH-R9] 버퍼 기한이 이미 지난 시각의 이벤트는 몫은 내지만 버퍼에 남기지 않는다")
  void anEventPastTheBufferDeadlineIsNotBuffered() throws Exception {
    harness.processWatermark1(millis(at(10, 17)));

    event(at(10, 6), view());

    assertThat(totals())
        .containsOnly(
            Map.entry(
                key(at(10, 6), CategoryActivity.UNKNOWN), new CategorySum(1, 0, 0, 0, 1, 0, 0)));
    assertThat(harness.keysWithState("buffer")).isZero();
    assertThat(List.of(count("late_versions"), count("late_order_changes"))).containsOnly(0L);
  }
}
