package io.tidelake.streaming.silverbehavior.rule;

import io.tidelake.streaming.silverbehavior.model.BehaviorFacts;
import io.tidelake.streaming.silverbehavior.model.Limits;
import java.time.Duration;
import java.util.Set;

/**
 * 이벤트가 silver에 들어갈 수 있는지의 규칙(SILVER-R4, R5). 상태도 시계도 쓰지 않는다.
 *
 * <p>판정은 그 이벤트의 값만으로 정해진다. 그래서 bronze를 다시 읽어도 같은 이벤트는 같은 판정을 받는다.
 */
public final class BehaviorRules {
  public static final String MISSING_PRODUCT = "MISSING_PRODUCT";
  public static final String INVALID_QUANTITY = "INVALID_QUANTITY";
  public static final String FUTURE_TIMESTAMP = "FUTURE_TIMESTAMP";
  public static final String LATE = "LATE";

  private static final Set<String> CART_EVENTS = Set.of("ADD_TO_CART", "REMOVE_FROM_CART");
  private static final Set<String> PRODUCT_EVENTS =
      Set.of("CLICK", "ADD_TO_CART", "REMOVE_FROM_CART");

  private BehaviorRules() {}

  /** 여러 규칙을 어기면 아래 순서에서 먼저 걸리는 사유 하나를 돌려준다(메인 레포 spec 004의 표와 같은 순서). */
  public static Verdict judge(BehaviorFacts event, Limits limits) {
    String type = event.eventType();
    if (PRODUCT_EVENTS.contains(type) && event.productId() == null) {
      return new Verdict.Quarantined(MISSING_PRODUCT, type + " event has no product_id");
    }
    if (CART_EVENTS.contains(type) && (event.quantity() == null || event.quantity() < 1)) {
      return new Verdict.Quarantined(
          INVALID_QUANTITY, type + " event has quantity " + event.quantity());
    }
    // 도착 시각에서 발생 시각을 뺀 값. 음수면 발생 시각이 도착보다 미래다.
    Duration delay = Duration.between(event.occurredAt(), event.arrivedAt());
    if (delay.negated().compareTo(limits.futureTolerance()) > 0) {
      return new Verdict.Quarantined(
          FUTURE_TIMESTAMP, "occurred_at is " + delay.negated() + " ahead of the arrival time");
    }
    // 판정 기간을 넘겨 온 이벤트는 중복 판정 상태가 이미 지워졌을 수 있어 처음인지 알 수 없다.
    if (delay.compareTo(limits.dedupPeriod()) > 0) {
      return new Verdict.Quarantined(LATE, "arrived " + delay + " after occurred_at");
    }
    return Verdict.ACCEPTED;
  }
}
