package io.tidelake.streaming.goldbehavior.rule;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.event;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.onPlatform;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.Limits;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class BehaviorCountsTest {
  private static final Duration MINUTE = Duration.ofMinutes(1);

  @Test
  @DisplayName("[GOLD-R2] 12:00:30에 발생한 이벤트는 구간 12:00의 그 종류와 플랫폼에 세어진다")
  void keyIsTheWindowOfTheOccurrenceWithTypeAndPlatform() {
    BehaviorEvent seen = onPlatform(view("product-1", "session-1", NOON.plusSeconds(30)), "IOS");

    assertThat(BehaviorCounts.key(seen, MINUTE))
        .isEqualTo(new CountKey(NOON.toEpochMilli(), "VIEW", "IOS"));
  }

  @Test
  @DisplayName("[GOLD-R2] 구간의 마지막 밀리초는 그 구간에, 다음 정각은 다음 구간에 속한다")
  void windowBoundaryBelongsToTheNextWindow() {
    long lastMs = NOON.plusSeconds(60).toEpochMilli() - 1;
    long nextMs = NOON.plusSeconds(60).toEpochMilli();

    assertThat(Windows.startOf(NOON.toEpochMilli(), MINUTE)).isEqualTo(NOON.toEpochMilli());
    assertThat(Windows.startOf(lastMs, MINUTE)).isEqualTo(NOON.toEpochMilli());
    assertThat(Windows.startOf(nextMs, MINUTE)).isEqualTo(nextMs);
  }

  @Test
  @DisplayName("[GOLD-R2] 구간의 길이는 설정이다: 5분 구간이면 12:03은 12:00에 속한다")
  void windowSizeIsConfigurable() {
    assertThat(Windows.startOf(NOON.plusSeconds(180).toEpochMilli(), Duration.ofMinutes(5)))
        .isEqualTo(NOON.toEpochMilli());
  }

  @Test
  @DisplayName("[GOLD-R8] 구간 12:00의 상태는 구간의 끝 + 허용 기간 1시간 + 순서 어긋남 허용 1분인 13:02까지 들고 있는다")
  void windowStateExpiresAfterLatenessAndOutOfOrderness() {
    Limits limits =
        new Limits(
            MINUTE,
            Duration.ofHours(1),
            Duration.ofMinutes(90),
            Duration.ofDays(1),
            Duration.ofMinutes(1));

    assertThat(Windows.expiresAt(NOON.toEpochMilli(), limits))
        .isEqualTo(NOON.plus(Duration.ofMinutes(62)).toEpochMilli());
  }

  @Test
  @DisplayName("[GOLD-R2] 종류가 UNKNOWN이고 상품이 없는 이벤트도 세어진다")
  void countsUnknownEventsWithoutProduct() {
    List<BehaviorEvent> events =
        List.of(
            view("product-1", "session-1", NOON.plusSeconds(1)),
            view(null, "session-2", NOON.plusSeconds(2)),
            event("UNKNOWN", null, null, "session-1", NOON.plusSeconds(3)),
            view("product-2", "session-1", NOON.plusSeconds(61)));

    Map<CountKey, Long> counts = new HashMap<>();
    events.forEach(e -> counts.merge(BehaviorCounts.key(e, MINUTE), 1L, Long::sum));

    assertThat(counts)
        .containsOnly(
            Map.entry(new CountKey(NOON.toEpochMilli(), "VIEW", "WEB"), 2L),
            Map.entry(new CountKey(NOON.toEpochMilli(), "UNKNOWN", "WEB"), 1L),
            Map.entry(new CountKey(NOON.plusSeconds(60).toEpochMilli(), "VIEW", "WEB"), 1L));
  }
}
