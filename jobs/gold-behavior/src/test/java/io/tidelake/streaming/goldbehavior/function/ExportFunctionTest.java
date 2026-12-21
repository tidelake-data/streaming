package io.tidelake.streaming.goldbehavior.function;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.arrivedAt;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.rule.SessionFunnels;
import io.tidelake.streaming.goldbehavior.rule.Windows;
import java.time.Duration;
import java.time.Instant;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.metrics.util.InterceptingOperatorMetricGroup;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** 연산자 테스트 하네스로 입력, 처리 시간, 워터마크를 직접 넣어 내보내는 값과 상태를 본다. */
class ExportFunctionTest {
  private static final Limits LIMITS =
      new Limits(
          Duration.ofMinutes(1),
          Duration.ofHours(1),
          Duration.ofMinutes(90),
          Duration.ofDays(1),
          Duration.ofMinutes(1));
  private static final Duration EXPORT_INTERVAL = Duration.ofSeconds(5);

  private final InterceptingOperatorMetricGroup metrics = new InterceptingOperatorMetricGroup();

  /** 구간 집계의 2차: 1차가 낸 부분 합(건수)을 키별로 더한다. */
  @Nested
  class WindowCounts {
    private static final CountKey KEY = new CountKey(NOON.toEpochMilli(), "VIEW", "WEB");
    private static final CountKey OTHER = new CountKey(NOON.toEpochMilli(), "CLICK", "WEB");
    // 구간 12:00의 끝(12:01) + 허용 기간 1시간 + 순서 어긋남 허용 1분.
    private static final long EXPIRY = Instant.parse("2026-12-15T13:02:00Z").toEpochMilli();

    private KeyedOneInputStreamOperatorTestHarness<
            CountKey, Tuple2<CountKey, Long>, Tuple2<CountKey, Long>>
        harness;

    @BeforeEach
    void open() throws Exception {
      harness =
          Harnesses.open(
              new ExportFunction<CountKey, Tuple2<CountKey, Long>, Long>(
                  partial -> partial.f1,
                  Long::sum,
                  ExportFunction.Lifetime.until(
                      (key, partial) -> Windows.expiresAt(key.windowStartMs(), LIMITS)),
                  Types.LONG,
                  EXPORT_INTERVAL),
              partial -> partial.f0,
              GoldTypes.COUNT_KEY,
              metrics);
      harness.setProcessingTime(0);
    }

    @AfterEach
    void close() throws Exception {
      harness.close();
    }

    private void process(CountKey key, long count) throws Exception {
      harness.processElement(new StreamRecord<>(Tuple2.of(key, count)));
    }

    @Test
    @DisplayName("[GOLD-R5] 구간 12:00의 이벤트 셋이 반영되면 워터마크 없이 내보내기 주기 뒤에 건수 3이 나온다")
    void exportsTheValueAfterTheIntervalWithoutAWatermark() throws Exception {
      process(KEY, 1);
      process(KEY, 1);
      process(KEY, 1);

      harness.setProcessingTime(4_999);
      assertThat(harness.extractOutputValues()).isEmpty();
      harness.setProcessingTime(5_000);

      assertThat(harness.extractOutputValues()).containsExactly(Tuple2.of(KEY, 3L));
    }

    @Test
    @DisplayName("[GOLD-R6] 값이 나간 키에 이벤트가 하나 더 오면 다음 주기에 고친 값 4가 나온다")
    void exportsTheCorrectedValueWhenMoreEventsArrive() throws Exception {
      process(KEY, 3);
      harness.setProcessingTime(5_000);

      harness.setProcessingTime(6_000);
      process(KEY, 1);
      harness.setProcessingTime(11_000);

      assertThat(harness.extractOutputValues())
          .containsExactly(Tuple2.of(KEY, 3L), Tuple2.of(KEY, 4L));
    }

    @Test
    @DisplayName("[GOLD-R6] 한 주기 안에 값이 여러 번 바뀌어도 키마다 최신 값 하나만 나온다")
    void exportsOnlyTheLatestValueOfEachKeyPerInterval() throws Exception {
      process(KEY, 1);
      harness.setProcessingTime(1_000);
      process(KEY, 2);
      process(OTHER, 5);
      harness.setProcessingTime(2_000);
      process(KEY, 3);

      harness.setProcessingTime(10_000);

      assertThat(harness.extractOutputValues())
          .containsExactlyInAnyOrder(Tuple2.of(KEY, 6L), Tuple2.of(OTHER, 5L));
    }

    @Test
    @DisplayName("[GOLD-R5] 값이 바뀌지 않은 키는 다시 내보내지 않는다")
    void doesNotExportAnUnchangedValueAgain() throws Exception {
      process(KEY, 3);
      harness.setProcessingTime(5_000);

      harness.setProcessingTime(60_000);

      assertThat(harness.extractOutputValues()).hasSize(1);
      assertThat(harness.numProcessingTimeTimers()).isZero();
    }

    @Test
    @DisplayName("[GOLD-R8] 워터마크가 구간의 끝 + 허용 기간 + 순서 어긋남 허용에 닿으면 남은 값을 내보내고 그 키의 상태가 없다")
    void exportsThePendingValueAndClearsStateWhenTheWindowExpires() throws Exception {
      process(KEY, 2);

      harness.processWatermark(new Watermark(EXPIRY));

      assertThat(harness.extractOutputValues()).containsExactly(Tuple2.of(KEY, 2L));
      assertThat(harness.numKeyedStateEntries()).isZero();
      assertThat(harness.numEventTimeTimers()).isZero();
      // 남은 처리 시간 타이머가 울려도 같은 값을 다시 내보내지 않는다.
      harness.setProcessingTime(5_000);
      assertThat(harness.extractOutputValues()).hasSize(1);
    }

    @Test
    @DisplayName("[GOLD-R8] 이미 내보낸 값은 상태를 지울 때 다시 내보내지 않는다")
    void doesNotExportAgainOnExpiryWhenNothingChanged() throws Exception {
      process(KEY, 2);
      harness.setProcessingTime(5_000);

      harness.processWatermark(new Watermark(EXPIRY));

      assertThat(harness.extractOutputValues()).containsExactly(Tuple2.of(KEY, 2L));
      assertThat(harness.numKeyedStateEntries()).isZero();
    }

    @Test
    @DisplayName("[GOLD-R8] 워터마크가 그 시각 바로 앞이면 상태가 남아 값을 이어 더한다")
    void keepsStateUntilTheWindowExpires() throws Exception {
      process(KEY, 2);
      harness.setProcessingTime(5_000);

      harness.processWatermark(new Watermark(EXPIRY - 1));
      process(KEY, 1);
      harness.setProcessingTime(10_000);

      assertThat(harness.extractOutputValues())
          .containsExactly(Tuple2.of(KEY, 2L), Tuple2.of(KEY, 3L));
    }
  }

  /** 세션 집계: 이벤트를 세션별로 합친다. 상태의 기한이 마지막 도착 시각을 따라 움직인다. */
  @Nested
  class Sessions {
    // 정오에 도착한 이벤트의 기한: 도착 + 보존 기간 1시간 30분 + 순서 어긋남 허용 1분.
    private static final long EXPIRY_OF_NOON = Instant.parse("2026-12-15T13:31:00Z").toEpochMilli();
    private static final Instant HALF_PAST = NOON.plus(Duration.ofMinutes(30));
    private static final long EXPIRY_OF_HALF_PAST =
        Instant.parse("2026-12-15T14:01:00Z").toEpochMilli();
    private static final long DAY_MS = Duration.ofDays(1).toMillis();

    private KeyedOneInputStreamOperatorTestHarness<
            String, BehaviorEvent, Tuple2<String, SessionSummary>>
        harness;

    @BeforeEach
    void open() throws Exception {
      harness =
          Harnesses.open(
              new ExportFunction<String, BehaviorEvent, SessionSummary>(
                  SessionFunnels::of,
                  SessionFunnels::merge,
                  new ExportFunction.Lifetime<>(
                      (key, event) -> SessionFunnels.expiresAt(event.arrivedAtMs(), LIMITS),
                      LIMITS.sessionMemory()),
                  GoldTypes.SESSION_SUMMARY,
                  EXPORT_INTERVAL),
              BehaviorEvent::sessionId,
              Types.STRING,
              metrics);
      harness.setProcessingTime(0);
    }

    @AfterEach
    void close() throws Exception {
      harness.close();
    }

    private void process(BehaviorEvent event) throws Exception {
      harness.processElement(new StreamRecord<>(event));
    }

    private static long ms(int secondsAfterNoon) {
      return NOON.plusSeconds(secondsAfterNoon).toEpochMilli();
    }

    @Test
    @DisplayName("[GOLD-R4] 세션의 이벤트가 반영되면 내보내기 주기 뒤에 그 세션의 요약이 나온다")
    void exportsTheSessionSummary() throws Exception {
      process(arrivedAt(view("p", "s", NOON.plusSeconds(10)), NOON.plusSeconds(11)));
      process(arrivedAt(click("p", "s", NOON.plusSeconds(40)), NOON.plusSeconds(41)));

      harness.setProcessingTime(5_000);

      assertThat(harness.extractOutputValues())
          .containsExactly(
              Tuple2.of("s", new SessionSummary(2, ms(10), ms(40), ms(10), ms(40), null)));
    }

    @Test
    @DisplayName("[GOLD-R8] 세션의 상태는 마지막 도착 시각 + 보존 기간 + 순서 어긋남 허용에 닿으면 없다. 도착이 이어지면 기한이 미뤄진다")
    void clearsTheSessionAfterTheLastArrivalPlusRetention() throws Exception {
      process(arrivedAt(view("p", "s", NOON), NOON));
      process(arrivedAt(click("p", "s", HALF_PAST), HALF_PAST));
      assertThat(harness.numEventTimeTimers()).isEqualTo(1);

      harness.processWatermark(new Watermark(EXPIRY_OF_NOON));
      assertThat(harness.numKeyedStateEntries()).isPositive();
      harness.processWatermark(new Watermark(EXPIRY_OF_HALF_PAST - 1));
      assertThat(harness.numKeyedStateEntries()).isPositive();
      harness.processWatermark(new Watermark(EXPIRY_OF_HALF_PAST));

      // 요약은 없고 "끝났다"는 기억 하나만 남는다.
      assertThat(harness.numKeyedStateEntries()).isEqualTo(1);
      assertThat(harness.numEventTimeTimers()).isEqualTo(1);
    }

    @Test
    @DisplayName("[GOLD-R4] 끝난 세션의 번호로 이벤트가 다시 오면 새 행을 만들지 않고 지표로 센다")
    void dropsAndCountsAnEventOfAClosedSession() throws Exception {
      process(arrivedAt(view("p", "s", NOON), NOON));
      harness.processWatermark(new Watermark(EXPIRY_OF_NOON));
      Instant later = NOON.plus(Duration.ofHours(2));

      process(arrivedAt(click("p", "s", later), later));
      harness.setProcessingTime(5_000);

      assertThat(harness.extractOutputValues())
          .containsExactly(
              Tuple2.of(
                  "s",
                  new SessionSummary(
                      1,
                      NOON.toEpochMilli(),
                      NOON.toEpochMilli(),
                      NOON.toEpochMilli(),
                      null,
                      null)));
      assertThat(Harnesses.count(metrics, "expired")).isEqualTo(1);
    }

    @Test
    @DisplayName("[GOLD-R8] 끝난 세션의 기억은 기억 기간(하루) 바로 앞까지 남고, 기간에 닿으면 없다")
    void forgetsAClosedSessionAfterTheMemoryPeriod() throws Exception {
      process(arrivedAt(view("p", "s", NOON), NOON));
      harness.processWatermark(new Watermark(EXPIRY_OF_NOON));

      harness.processWatermark(new Watermark(EXPIRY_OF_NOON + DAY_MS - 1));
      assertThat(harness.numKeyedStateEntries()).isEqualTo(1);
      harness.processWatermark(new Watermark(EXPIRY_OF_NOON + DAY_MS));

      assertThat(harness.numKeyedStateEntries()).isZero();
      assertThat(harness.numEventTimeTimers()).isZero();
    }

    @Test
    @DisplayName("[GOLD-R8] 먼저 도착한 이벤트가 나중에 처리돼도 세션의 기한이 당겨지지 않는다")
    void anEarlierArrivalDoesNotShortenTheRetention() throws Exception {
      process(arrivedAt(click("p", "s", HALF_PAST), HALF_PAST));
      process(arrivedAt(view("p", "s", NOON), NOON));

      harness.processWatermark(new Watermark(EXPIRY_OF_NOON));

      assertThat(harness.numKeyedStateEntries()).isPositive();
      assertThat(harness.numEventTimeTimers()).isEqualTo(1);
    }

    @Test
    @DisplayName("[GOLD-R4] 상태가 없는 세션에 보존 기간이 지난 이벤트가 오면 넣지 않고 지표로 센다")
    void dropsAndCountsAnEventOlderThanTheRetention() throws Exception {
      harness.processWatermark(new Watermark(EXPIRY_OF_NOON));

      process(arrivedAt(view("p", "s", NOON), NOON));
      harness.setProcessingTime(5_000);

      assertThat(harness.extractOutputValues()).isEmpty();
      assertThat(harness.numKeyedStateEntries()).isZero();
      assertThat(Harnesses.count(metrics, "expired")).isEqualTo(1);
    }

    @Test
    @DisplayName("[GOLD-R4] 살아 있는 세션에는 순서가 어긋나 늦게 처리된 이벤트도 넣는다")
    void mergesAnOutOfOrderEventIntoALiveSession() throws Exception {
      process(arrivedAt(click("p", "s", HALF_PAST), HALF_PAST));
      harness.processWatermark(new Watermark(EXPIRY_OF_NOON));

      process(arrivedAt(view("p", "s", NOON), NOON));
      harness.setProcessingTime(5_000);

      assertThat(harness.extractOutputValues())
          .containsExactly(
              Tuple2.of(
                  "s",
                  new SessionSummary(
                      2,
                      NOON.toEpochMilli(),
                      HALF_PAST.toEpochMilli(),
                      NOON.toEpochMilli(),
                      HALF_PAST.toEpochMilli(),
                      null)));
      assertThat(Harnesses.count(metrics, "expired")).isZero();
    }
  }
}
