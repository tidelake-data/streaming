package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;

/** 세션별 이벤트 수와 조회·클릭·담기에 처음 도달한 시각(GOLD-R4). */
public final class SessionFunnels {
  private SessionFunnels() {}

  /** 이벤트 하나의 몫. */
  public static SessionSummary of(BehaviorEvent event) {
    long at = event.occurredAtMs();
    String type = event.eventType();
    return new SessionSummary(
        1,
        at,
        at,
        type.equals("VIEW") ? at : null,
        type.equals("CLICK") ? at : null,
        type.equals("ADD_TO_CART") ? at : null);
  }

  /** 두 요약을 합친다. 더하기와 최솟값·최댓값이라 묶는 순서와 무관하다(GOLD-R7). */
  public static SessionSummary merge(SessionSummary left, SessionSummary right) {
    return new SessionSummary(
        left.eventCount() + right.eventCount(),
        Math.min(left.firstEventAtMs(), right.firstEventAtMs()),
        Math.max(left.lastEventAtMs(), right.lastEventAtMs()),
        earlier(left.firstViewAtMs(), right.firstViewAtMs()),
        earlier(left.firstClickAtMs(), right.firstClickAtMs()),
        earlier(left.firstAddToCartAtMs(), right.firstAddToCartAtMs()));
  }

  /** 그 시각에 도착한 이벤트가 세션의 상태를 붙들어 두는 기한(GOLD-R8): 도착 시각 + 세션 보존 기간 + 순서 어긋남 허용. */
  public static long expiresAt(long arrivedAtMs, Limits limits) {
    return arrivedAtMs + limits.sessionRetention().toMillis() + limits.outOfOrderness().toMillis();
  }

  /** 단계의 순서는 도착 순서가 아니라 발생 시각으로 가린다. 한쪽에만 있으면 그 값이다. */
  private static Long earlier(Long left, Long right) {
    if (left == null) {
      return right;
    }
    return right == null ? left : Long.valueOf(Math.min(left, right));
  }
}
