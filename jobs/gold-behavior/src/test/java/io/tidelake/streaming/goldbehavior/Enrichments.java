package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.Units;
import java.time.Duration;
import java.time.Instant;

/** 결합 테스트의 입력을 만든다. 시각은 UTC 마이크로초다. 테스트는 달라지는 값만 넘긴다. */
public final class Enrichments {
  /** 기본 설정과 같다: 구간 1분, 허용 기간 1시간, 세션 90분, 기억 하루, 순서 어긋남 1분. */
  public static final Limits LIMITS =
      new Limits(
          Duration.ofMinutes(1),
          Duration.ofHours(1),
          Duration.ofMinutes(90),
          Duration.ofDays(1),
          Duration.ofMinutes(1));

  public static final Duration CORRECTION = Duration.ofMinutes(10);

  private Enrichments() {}

  /** 그날 hh:mm의 UTC 마이크로초. */
  public static long at(int hour, int minute) {
    return micros(Instant.parse("2026-12-15T00:00:00Z").plusSeconds(3600L * hour + 60L * minute));
  }

  public static long micros(Instant instant) {
    return instant.getEpochSecond() * 1_000_000 + instant.getNano() / 1_000;
  }

  public static long millis(long micros) {
    return Math.floorDiv(micros, 1_000);
  }

  public static ProductVersion version(long lsn, long startUs, String category, long price) {
    return new ProductVersion(lsn, startUs, category, price);
  }

  public static Units addToCart(long quantity) {
    return new Units(0, 0, 1, quantity, 1, 0, 0);
  }

  public static Units view() {
    return new Units(1, 0, 0, 0, 1, 0, 0);
  }

  public static Units order(long count, long amount) {
    return new Units(0, 0, 0, 0, 0, count, amount);
  }
}
