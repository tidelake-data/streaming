package io.tidelake.streaming.goldbehavior.rule;

import java.time.Duration;

/** 발생 시각을 구간으로 자른다. */
public final class Windows {
  private Windows() {}

  /** 그 시각이 속한 구간의 시작(UTC 밀리초). 12:00:30은 1분 구간 12:00:00에 속한다. */
  public static long startOf(long occurredAtMs, Duration size) {
    return Math.floorDiv(occurredAtMs, size.toMillis()) * size.toMillis();
  }
}
