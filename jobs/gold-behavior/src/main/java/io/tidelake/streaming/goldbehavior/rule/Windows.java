package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.Limits;
import java.time.Duration;

/** 발생 시각을 구간으로 자른다. */
public final class Windows {
  private Windows() {}

  /** 그 시각이 속한 구간의 시작(UTC 밀리초). 12:00:30은 1분 구간 12:00:00에 속한다. */
  public static long startOf(long occurredAtMs, Duration size) {
    return Math.floorDiv(occurredAtMs, size.toMillis()) * size.toMillis();
  }

  /**
   * 그 구간의 상태를 들고 있는 기한(GOLD-R8): 구간의 끝 + 늦은 이벤트 허용 기간 + 순서 어긋남 허용.
   *
   * <p>silver의 이벤트는 도착 시각이 발생 시각 + 허용 기간 이하라, 도착 시각 기준 워터마크가 이 시각에 닿은 뒤에는 그 구간의 이벤트가 오지 않는다.
   */
  public static long expiresAt(long windowStartMs, Limits limits) {
    return windowStartMs
        + limits.window().toMillis()
        + limits.lateness().toMillis()
        + limits.outOfOrderness().toMillis();
  }

  /** 마이크로초 시각을 밀리초로 내린다. 구간과 워터마크는 밀리초다. */
  public static long millisOf(long epochMicros) {
    return Math.floorDiv(epochMicros, MICROS_PER_MILLI);
  }

  private static final long MICROS_PER_MILLI = 1_000;
}
