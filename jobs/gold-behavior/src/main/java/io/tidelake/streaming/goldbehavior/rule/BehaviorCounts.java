package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import java.time.Duration;

/** 구간, 행동 종류, 플랫폼별 건수(GOLD-R2). 값은 건수 하나라 더하기만 한다. */
public final class BehaviorCounts {
  private BehaviorCounts() {}

  /** 이벤트가 세어질 키. 모든 이벤트가 하나씩 세어진다(종류가 UNKNOWN이어도). */
  public static CountKey key(BehaviorEvent event, Duration window) {
    return new CountKey(
        Windows.startOf(event.occurredAtMs(), window), event.eventType(), event.platform());
  }
}
