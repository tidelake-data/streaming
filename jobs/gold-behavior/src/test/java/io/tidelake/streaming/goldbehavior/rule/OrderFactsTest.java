package io.tidelake.streaming.goldbehavior.rule;

import static io.tidelake.streaming.goldbehavior.Enrichments.LIMITS;
import static io.tidelake.streaming.goldbehavior.Enrichments.at;
import static io.tidelake.streaming.goldbehavior.Enrichments.millis;
import static io.tidelake.streaming.goldbehavior.Enrichments.order;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.OrderChange;
import io.tidelake.streaming.goldbehavior.model.OrderState;
import io.tidelake.streaming.goldbehavior.rule.OrderFacts.Applied;
import io.tidelake.streaming.goldbehavior.rule.OrderFacts.TimedUnits;
import java.util.Optional;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class OrderFactsTest {
  private static final long ORDERED = at(10, 1);

  private static OrderChange change(long lsn, boolean counted, long amount) {
    return new OrderChange("order-1", lsn, counted, amount);
  }

  @Test
  @DisplayName("[ENRICH-R5] 삭제가 아니고 CANCELLED가 아닌 주문만 집계에 든다")
  void countsOnlyLiveOrders() {
    assertThat(OrderFacts.counts("c", "CREATED")).isTrue();
    assertThat(OrderFacts.counts("u", "PAID")).isTrue();
    assertThat(OrderFacts.counts("r", "SHIPPED")).isTrue();
    assertThat(OrderFacts.counts("u", "CANCELLED")).isFalse();
    assertThat(OrderFacts.counts("d", "CREATED")).isFalse();
  }

  @Test
  @DisplayName("[ENRICH-R5] 처음 온 주문은 주문 수 1과 금액을 더한다")
  void addsANewOrder() {
    Optional<Applied> applied = OrderFacts.apply(null, change(10, true, 30000), ORDERED);

    assertThat(applied)
        .contains(
            new Applied(
                new OrderState(10, ORDERED, true, 30000),
                java.util.List.of(new TimedUnits(ORDERED, order(1, 30000)))));
  }

  @Test
  @DisplayName("[ENRICH-R5] CREATED에서 CANCELLED로 바뀌거나 삭제되면 앞서 든 몫을 뺀다")
  void retractsACancelledOrDeletedOrder() {
    OrderState created = new OrderState(10, ORDERED, true, 30000);

    Applied cancelled = OrderFacts.apply(created, change(12, false, 30000), ORDERED).orElseThrow();
    Applied deleted = OrderFacts.apply(created, change(13, false, 30000), ORDERED).orElseThrow();

    assertThat(cancelled.deltas()).containsExactly(new TimedUnits(ORDERED, order(-1, -30000)));
    assertThat(cancelled.next()).isEqualTo(new OrderState(12, ORDERED, false, 30000));
    assertThat(deleted.deltas()).containsExactly(new TimedUnits(ORDERED, order(-1, -30000)));
  }

  @Test
  @DisplayName("[ENRICH-R5] 같거나 작은 source_lsn의 레코드는 버린다")
  void dropsRecordsThatAreNotNewer() {
    OrderState applied = new OrderState(10, ORDERED, true, 30000);

    assertThat(OrderFacts.apply(applied, change(10, false, 0), ORDERED)).isEmpty();
    assertThat(OrderFacts.apply(applied, change(9, false, 0), ORDERED)).isEmpty();
  }

  @Test
  @DisplayName("[ENRICH-R5] 금액이 바뀌면 차이만 더하고, 집계에 들지 않은 주문이 다시 바뀌어도 몫이 없다")
  void addsOnlyTheDifference() {
    OrderState counted = new OrderState(10, ORDERED, true, 30000);
    OrderState cancelled = new OrderState(10, ORDERED, false, 30000);

    assertThat(OrderFacts.apply(counted, change(11, true, 45000), ORDERED).orElseThrow().deltas())
        .containsExactly(new TimedUnits(ORDERED, order(0, 15000)));
    assertThat(OrderFacts.apply(counted, change(11, true, 30000), ORDERED).orElseThrow().deltas())
        .isEmpty();
    assertThat(OrderFacts.apply(cancelled, change(11, false, 0), ORDERED).orElseThrow().deltas())
        .isEmpty();
  }

  @Test
  @DisplayName("[ENRICH-R5] 주문 시각이 다른 레코드가 오면 옛 시각에서 빼고 새 시각에 더한다")
  void movesAnOrderWhoseTimeChanged() {
    OrderState counted = new OrderState(10, ORDERED, true, 30000);
    long later = at(10, 3);

    assertThat(OrderFacts.apply(counted, change(11, true, 30000), later).orElseThrow().deltas())
        .containsExactly(
            new TimedUnits(ORDERED, order(-1, -30000)), new TimedUnits(later, order(1, 30000)));
  }

  @Test
  @DisplayName("[ENRICH-R8] [ENRICH-R9] 주문 상태의 기한은 주문 시각이 속한 구간의 끝 + 허용 기간 + 순서 어긋남 허용이다")
  void orderDeadlineIsTheWindowDeadline() {
    assertThat(OrderFacts.expiresAt(at(10, 1) + 30_000_000, LIMITS)).isEqualTo(millis(at(11, 3)));
  }
}
