package io.tidelake.streaming.silverbehavior.rule;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.silverbehavior.model.BehaviorFacts;
import io.tidelake.streaming.silverbehavior.model.Limits;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BehaviorRulesTest {
  private static final Limits LIMITS =
      new Limits(Duration.ofMinutes(5), Duration.ofHours(1), Duration.ofMinutes(1));
  private static final Instant NOON = Instant.parse("2026-12-15T12:00:00Z");

  private static BehaviorFacts event(String type, String product, Integer quantity) {
    return new BehaviorFacts(type, product, quantity, NOON.minusSeconds(1), NOON);
  }

  /** 도착 시각이 정오인 조회 이벤트. 발생 시각만 바꾼다. */
  private static BehaviorFacts occurred(Instant occurredAt) {
    return new BehaviorFacts("VIEW", "product-0001", null, occurredAt, NOON);
  }

  private static String reason(Verdict verdict) {
    assertThat(verdict).isInstanceOf(Verdict.Quarantined.class);
    return ((Verdict.Quarantined) verdict).reason();
  }

  @ParameterizedTest
  @CsvSource({
    "VIEW,product-0001,",
    "VIEW,,",
    "CLICK,product-0001,",
    "ADD_TO_CART,product-0001,1",
    "REMOVE_FROM_CART,product-0001,5"
  })
  @DisplayName("[SILVER-R5] 규칙을 지킨 이벤트는 통과한다")
  void acceptsEventsThatFollowTheRules(String type, String product, Integer quantity) {
    assertThat(BehaviorRules.judge(event(type, product, quantity), LIMITS))
        .isEqualTo(Verdict.ACCEPTED);
  }

  @ParameterizedTest
  @CsvSource({"UNKNOWN,,", "UNKNOWN,product-0001,", "UNKNOWN,product-0001,2"})
  @DisplayName("[SILVER-R11] event_type이 UNKNOWN으로 읽힌 이벤트는 UNKNOWN_EVENT_TYPE이다")
  void quarantinesUnknownEventType(String type, String product, Integer quantity) {
    Verdict verdict = BehaviorRules.judge(event(type, product, quantity), LIMITS);

    assertThat(reason(verdict)).isEqualTo("UNKNOWN_EVENT_TYPE");
    assertThat(((Verdict.Quarantined) verdict).detail()).contains("event_type");
  }

  @Test
  @DisplayName("[SILVER-R11] 종류를 모르면 다른 규칙보다 먼저 UNKNOWN_EVENT_TYPE으로 판정한다")
  void unknownEventTypeComesBeforeEveryOtherRule() {
    Instant longAgo = NOON.minus(Duration.ofHours(2));
    BehaviorFacts unknownAndLate = new BehaviorFacts("UNKNOWN", null, null, longAgo, NOON);
    BehaviorFacts unknownAndFuture =
        new BehaviorFacts("UNKNOWN", null, null, NOON.plus(Duration.ofDays(1)), NOON);

    assertThat(reason(BehaviorRules.judge(unknownAndLate, LIMITS))).isEqualTo("UNKNOWN_EVENT_TYPE");
    assertThat(reason(BehaviorRules.judge(unknownAndFuture, LIMITS)))
        .isEqualTo("UNKNOWN_EVENT_TYPE");
  }

  @ParameterizedTest
  @CsvSource({"CLICK,", "ADD_TO_CART,1", "REMOVE_FROM_CART,1"})
  @DisplayName("[SILVER-R5] 상품이 있어야 하는 행동에 product_id가 없으면 MISSING_PRODUCT다")
  void quarantinesMissingProduct(String type, Integer quantity) {
    assertThat(reason(BehaviorRules.judge(event(type, null, quantity), LIMITS)))
        .isEqualTo("MISSING_PRODUCT");
  }

  @ParameterizedTest
  @CsvSource({"ADD_TO_CART,", "ADD_TO_CART,0", "REMOVE_FROM_CART,-1", "REMOVE_FROM_CART,"})
  @DisplayName("[SILVER-R5] 장바구니 행동의 수량이 없거나 1보다 작으면 INVALID_QUANTITY다")
  void quarantinesInvalidQuantity(String type, Integer quantity) {
    assertThat(reason(BehaviorRules.judge(event(type, "product-0001", quantity), LIMITS)))
        .isEqualTo("INVALID_QUANTITY");
  }

  @Test
  @DisplayName("[SILVER-R5] 발생 시각이 도착 시각보다 5분 넘게 앞서면 FUTURE_TIMESTAMP다. 정확히 5분은 통과한다")
  void quarantinesFutureTimestampBeyondTolerance() {
    assertThat(BehaviorRules.judge(occurred(NOON.plus(Duration.ofMinutes(5))), LIMITS))
        .isEqualTo(Verdict.ACCEPTED);
    assertThat(
            reason(
                BehaviorRules.judge(
                    occurred(NOON.plus(Duration.ofMinutes(5)).plusMillis(1)), LIMITS)))
        .isEqualTo("FUTURE_TIMESTAMP");
    assertThat(reason(BehaviorRules.judge(occurred(NOON.plus(Duration.ofDays(3))), LIMITS)))
        .isEqualTo("FUTURE_TIMESTAMP");
  }

  @Test
  @DisplayName("[SILVER-R4] 도착이 12:00일 때 발생 10:59는 LATE, 11:00과 11:01은 통과한다")
  void quarantinesEventsThatArriveAfterTheDedupPeriod() {
    assertThat(reason(BehaviorRules.judge(occurred(Instant.parse("2026-12-15T10:59:00Z")), LIMITS)))
        .isEqualTo("LATE");
    assertThat(BehaviorRules.judge(occurred(Instant.parse("2026-12-15T11:00:00Z")), LIMITS))
        .isEqualTo(Verdict.ACCEPTED);
    assertThat(BehaviorRules.judge(occurred(Instant.parse("2026-12-15T11:01:00Z")), LIMITS))
        .isEqualTo(Verdict.ACCEPTED);
  }

  @Test
  @DisplayName("[SILVER-R4] 판정 기간은 설정을 따른다")
  void latenessFollowsTheConfiguredPeriod() {
    Limits tenMinutes =
        new Limits(Duration.ofMinutes(5), Duration.ofMinutes(10), Duration.ofMinutes(1));

    assertThat(
            reason(BehaviorRules.judge(occurred(NOON.minus(Duration.ofMinutes(11))), tenMinutes)))
        .isEqualTo("LATE");
    assertThat(BehaviorRules.judge(occurred(NOON.minus(Duration.ofMinutes(11))), LIMITS))
        .isEqualTo(Verdict.ACCEPTED);
  }

  @Test
  @DisplayName("[SILVER-R5] 여러 규칙을 어기면 표의 순서에서 먼저 나오는 사유 하나를 쓴다")
  void reportsTheFirstBrokenRuleInTableOrder() {
    Instant longAgo = NOON.minus(Duration.ofHours(2));
    BehaviorFacts noProductNoQuantityLate =
        new BehaviorFacts("ADD_TO_CART", null, null, longAgo, NOON);
    BehaviorFacts noQuantityLate =
        new BehaviorFacts("ADD_TO_CART", "product-0001", 0, longAgo, NOON);

    assertThat(reason(BehaviorRules.judge(noProductNoQuantityLate, LIMITS)))
        .isEqualTo("MISSING_PRODUCT");
    assertThat(reason(BehaviorRules.judge(noQuantityLate, LIMITS))).isEqualTo("INVALID_QUANTITY");
  }

  @Test
  @DisplayName("[SILVER-R5] 격리 사유에는 사람이 읽을 설명이 붙는다")
  void explainsWhyTheEventWasQuarantined() {
    Verdict verdict = BehaviorRules.judge(event("CLICK", null, null), LIMITS);

    assertThat(((Verdict.Quarantined) verdict).detail()).contains("CLICK").contains("product_id");
  }

  @Test
  @DisplayName("[SILVER-R6] 중복 판정 상태는 발생 시각 + 판정 기간 + 순서 어긋남 허용까지 들고 있는다")
  void dedupStateIsKeptUntilThePeriodAndOutOfOrdernessHavePassed() {
    assertThat(DedupRetention.expiresAt(NOON, LIMITS))
        .isEqualTo(Instant.parse("2026-12-15T13:01:00Z"));
  }
}
