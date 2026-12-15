package io.tidelake.streaming.silverbehavior.rule;

import io.tidelake.streaming.silverbehavior.model.Limits;
import java.time.Instant;

/** 중복 판정 상태를 언제까지 들고 있을지(SILVER-R6). */
public final class DedupRetention {
  private DedupRetention() {}

  /**
   * 도착 시각 기준 워터마크가 이 시각을 지나면 상태를 지운다.
   *
   * <p>통과한 이벤트는 도착 시각이 발생 시각 + 판정 기간 이하다({@link BehaviorRules}의 LATE). 같은 이벤트의 중복도 그 안에 도착한 것만 여기까지
   * 오므로, 그때까지 상태가 있으면 중복을 놓치지 않는다. 워터마크는 읽는 파일 묶음 단위로 나아가 도착 순서와 조금 어긋날 수 있어 그 폭만큼 더 들고 있는다.
   */
  public static Instant expiresAt(Instant occurredAt, Limits limits) {
    return occurredAt.plus(limits.dedupPeriod()).plus(limits.outOfOrderness());
  }
}
