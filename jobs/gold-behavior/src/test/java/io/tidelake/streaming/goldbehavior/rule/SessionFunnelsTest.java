package io.tidelake.streaming.goldbehavior.rule;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.addToCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.event;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.removeFromCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SessionFunnelsTest {
  private static long ms(int secondsAfterNoon) {
    return NOON.plusSeconds(secondsAfterNoon).toEpochMilli();
  }

  private static SessionSummary summary(List<BehaviorEvent> events) {
    return events.stream().map(SessionFunnels::of).reduce(SessionFunnels::merge).orElseThrow();
  }

  @Test
  @DisplayName("[GOLD-R4] 조회 하나뿐인 세션은 이벤트 수 1, 처음과 마지막이 그 시각이고 클릭과 담기는 없다")
  void aSingleViewReachesOnlyTheViewStep() {
    assertThat(SessionFunnels.of(view("p", "s", NOON.plusSeconds(10))))
        .isEqualTo(new SessionSummary(1, ms(10), ms(10), ms(10), null, null));
  }

  @Test
  @DisplayName("[GOLD-R4] 클릭은 클릭의, 담기는 담기의 첫 시각이 되고 빼기와 UNKNOWN은 어느 단계도 아니다")
  void eachTypeSetsOnlyItsOwnStep() {
    assertThat(SessionFunnels.of(click("p", "s", NOON)))
        .isEqualTo(new SessionSummary(1, ms(0), ms(0), null, ms(0), null));
    assertThat(SessionFunnels.of(addToCart("p", 2, "s", NOON)))
        .isEqualTo(new SessionSummary(1, ms(0), ms(0), null, null, ms(0)));
    assertThat(SessionFunnels.of(removeFromCart("p", 2, "s", NOON)))
        .isEqualTo(new SessionSummary(1, ms(0), ms(0), null, null, null));
    assertThat(SessionFunnels.of(event("UNKNOWN", null, null, "s", NOON)))
        .isEqualTo(new SessionSummary(1, ms(0), ms(0), null, null, null));
  }

  @Test
  @DisplayName("[GOLD-R4] 조회 2, 클릭 1, 담기 1, 빼기 1인 세션은 이벤트 수 5와 단계별 가장 이른 시각을 가진다")
  void mergingKeepsTheEarliestTimeOfEachStep() {
    List<BehaviorEvent> events =
        List.of(
            view("p", "s", NOON.plusSeconds(20)),
            view("p", "s", NOON.plusSeconds(5)),
            click("p", "s", NOON.plusSeconds(30)),
            addToCart("p", 1, "s", NOON.plusSeconds(90)),
            removeFromCart("p", 1, "s", NOON.plusSeconds(120)));

    assertThat(summary(events))
        .isEqualTo(new SessionSummary(5, ms(5), ms(120), ms(5), ms(30), ms(90)));
  }

  @Test
  @DisplayName("[GOLD-R4] 한쪽에만 있는 단계는 그 시각을 쓰고, 양쪽에 없는 단계는 없는 채로 둔다")
  void mergingHandlesMissingSteps() {
    SessionSummary viewOnly = SessionFunnels.of(view("p", "s", NOON.plusSeconds(1)));
    SessionSummary clickOnly = SessionFunnels.of(click("p", "s", NOON.plusSeconds(2)));

    assertThat(SessionFunnels.merge(viewOnly, clickOnly))
        .isEqualTo(new SessionSummary(2, ms(1), ms(2), ms(1), ms(2), null));
    assertThat(SessionFunnels.merge(clickOnly, viewOnly))
        .isEqualTo(new SessionSummary(2, ms(1), ms(2), ms(1), ms(2), null));
  }

  @Test
  @DisplayName("[GOLD-R4] 늦게 도착한 이벤트의 발생 시각이 더 이르면 첫 시각이 당겨진다")
  void aLateEventPullsTheFirstTimesEarlier() {
    SessionSummary soFar =
        summary(
            List.of(view("p", "s", NOON.plusSeconds(600)), click("p", "s", NOON.plusSeconds(700))));

    SessionSummary withLate = SessionFunnels.merge(soFar, SessionFunnels.of(view("p", "s", NOON)));

    assertThat(withLate).isEqualTo(new SessionSummary(3, ms(0), ms(700), ms(0), ms(700), null));
  }

  @Test
  @DisplayName("[GOLD-R8] 정오에 도착한 이벤트는 세션의 상태를 보존 기간 1시간 30분 + 순서 어긋남 허용 1분인 13:31까지 붙들어 둔다")
  void sessionStateExpiresAfterRetentionAndOutOfOrderness() {
    Limits limits =
        new Limits(
            Duration.ofMinutes(1),
            Duration.ofHours(1),
            Duration.ofMinutes(90),
            Duration.ofDays(1),
            Duration.ofMinutes(1));

    assertThat(SessionFunnels.expiresAt(NOON.toEpochMilli(), limits))
        .isEqualTo(NOON.plus(Duration.ofMinutes(91)).toEpochMilli());
  }

  @Test
  @DisplayName("[GOLD-R7] 같은 이벤트를 어떤 순서로, 어떻게 나눠 합쳐도 요약이 같다")
  void mergeDoesNotDependOnOrderOrGrouping() {
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < 30; i++) {
      events.add(
          switch (i % 3) {
            case 0 -> view("p", "s", NOON.plusSeconds(100 - i));
            case 1 -> click("p", "s", NOON.plusSeconds(200 + i));
            default -> addToCart("p", 1, "s", NOON.plusSeconds(300 - i));
          });
    }
    List<BehaviorEvent> shuffled = new ArrayList<>(events);
    Collections.shuffle(shuffled, new Random(7));

    SessionSummary inOrder = summary(events);
    SessionSummary outOfOrder = summary(shuffled);
    SessionSummary inTwoParts =
        SessionFunnels.merge(summary(shuffled.subList(0, 11)), summary(shuffled.subList(11, 30)));

    assertThat(inOrder.eventCount()).isEqualTo(30);
    assertThat(outOfOrder).isEqualTo(inOrder);
    assertThat(inTwoParts).isEqualTo(inOrder);
  }
}
