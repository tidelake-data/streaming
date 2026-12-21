package io.tidelake.streaming.goldbehavior.function;

import java.io.Serializable;
import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.function.SerializableFunction;

/**
 * 키마다 값을 합치고, 값이 바뀐 키의 최신 값을 내보내기 주기마다 하나씩 낸다(GOLD-R5, R6).
 *
 * <p>값을 내는 때는 워터마크와 무관하다. 워터마크는 상태를 지우는 데만 쓴다. 처리 시간은 언제 낼지만 정하고, 값은 합치기라 순서와 무관하다(GOLD-R7).
 *
 * <p>상태: 키마다 합친 값, 상태의 기한, "아직 내보내지 않은 변경이 있다"는 표시. 기한(GOLD-R8)은 입력마다 {@link Expiry}가 정하고 가장 늦은 것을
 * 따른다. 워터마크가 기한에 닿으면 남은 변경을 내보내고 지운다. 상태가 없는 키에 기한이 이미 지난 입력이 오면 새 상태를 만들지 않고 지표로 센다(옛 값을 작은 값으로
 * 덮어쓰지 않게).
 *
 * <p>기한이 입력마다 다른 키(세션)는 지운 뒤에 기한이 아직 남은 입력이 다시 올 수 있다. 그대로 두면 새 값이 앞서 나간 값을 작은 값으로 덮어쓴다(Iceberg는 새
 * 행으로 바뀌고 ClickHouse는 이벤트 수가 큰 옛 행이 남아 어긋난다). 그래서 지울 때 "끝났다"는 표시를 {@link Lifetime#closedMemory()}만큼
 * 남기고, 그동안 온 입력은 넣지 않고 지표로 센다(GOLD-R4). 표시는 키마다 숫자 하나이고 기억 기간 뒤 타이머로 지운다.
 */
public final class ExportFunction<K, I, A> extends KeyedProcessFunction<K, I, Tuple2<K, A>> {
  private static final long serialVersionUID = 1L;

  /** 그 입력이 반영된 키의 상태를 언제까지 들고 있을지(이벤트 시간, UTC 밀리초). */
  public interface Expiry<K, I> extends Serializable {
    long at(K key, I element);
  }

  /**
   * 키의 상태를 들고 있는 기간.
   *
   * @param expiry 입력마다의 기한
   * @param closedMemory 상태를 지운 뒤 그 키를 "끝났다"고 기억하는 기간. 0이면 기억하지 않는다
   */
  public record Lifetime<K, I>(Expiry<K, I> expiry, Duration closedMemory) implements Serializable {
    /** 기한이 키에서 정해져(구간) 지운 뒤에 오는 입력이 기한만으로 걸러지는 경우. */
    public static <K, I> Lifetime<K, I> until(Expiry<K, I> expiry) {
      return new Lifetime<>(expiry, Duration.ZERO);
    }
  }

  private final SerializableFunction<I, A> toSum;
  private final ReduceFunction<A> merge;
  private final Expiry<K, I> expiry;
  private final TypeInformation<A> sumType;
  private final long closedMemoryMs;
  private final long exportIntervalMs;
  private transient ValueState<A> total;
  private transient ValueState<Long> expiresAt;
  private transient ValueState<Boolean> changed;
  private transient ValueState<Long> closedUntil;
  private transient Counter expired;

  /**
   * @param toSum 입력 하나의 몫
   * @param merge 두 값을 합치는 방법
   * @param exportInterval 값을 내보내는 주기(처리 시간)
   */
  public ExportFunction(
      SerializableFunction<I, A> toSum,
      ReduceFunction<A> merge,
      Lifetime<K, I> lifetime,
      TypeInformation<A> sumType,
      Duration exportInterval) {
    this.toSum = toSum;
    this.merge = merge;
    this.expiry = lifetime.expiry();
    this.closedMemoryMs = lifetime.closedMemory().toMillis();
    this.sumType = sumType;
    this.exportIntervalMs = exportInterval.toMillis();
  }

  @Override
  public void open(OpenContext context) {
    total = getRuntimeContext().getState(new ValueStateDescriptor<>("total", sumType));
    expiresAt = getRuntimeContext().getState(new ValueStateDescriptor<>("expires-at", Types.LONG));
    changed = getRuntimeContext().getState(new ValueStateDescriptor<>("changed", Types.BOOLEAN));
    closedUntil =
        getRuntimeContext().getState(new ValueStateDescriptor<>("closed-until", Types.LONG));
    expired = getRuntimeContext().getMetricGroup().counter("expired");
  }

  @Override
  public void processElement(I element, Context context, Collector<Tuple2<K, A>> out)
      throws Exception {
    if (closedUntil.value() != null) {
      expired.inc();
      return;
    }
    TimerService timers = context.timerService();
    long elementExpiry = expiry.at(context.getCurrentKey(), element);
    A before = total.value();
    if (before == null && timers.currentWatermark() >= elementExpiry) {
      expired.inc();
      return;
    }
    A mine = toSum.apply(element);
    total.update(before == null ? mine : merge.reduce(before, mine));
    Long current = expiresAt.value();
    if (current == null || elementExpiry > current) {
      if (current != null) {
        timers.deleteEventTimeTimer(current);
      }
      timers.registerEventTimeTimer(elementExpiry);
      expiresAt.update(elementExpiry);
    }
    if (changed.value() == null) {
      changed.update(true);
      timers.registerProcessingTimeTimer(timers.currentProcessingTime() + exportIntervalMs);
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Tuple2<K, A>> out)
      throws Exception {
    // 주기 타이머와 기한 타이머 모두 남은 변경을 내보낸다. 이미 나간 값은 다시 내보내지 않는다.
    if (changed.value() != null) {
      out.collect(Tuple2.of(context.getCurrentKey(), total.value()));
      changed.clear();
    }
    if (context.timeDomain() != TimeDomain.EVENT_TIME) {
      return;
    }
    // 끝난 키에는 새 상태가 생기지 않으므로 이때의 이벤트 시간 타이머는 기억을 지우는 것 하나뿐이다.
    if (closedUntil.value() != null) {
      closedUntil.clear();
      return;
    }
    total.clear();
    expiresAt.clear();
    if (closedMemoryMs > 0) {
      long until = timestamp + closedMemoryMs;
      closedUntil.update(until);
      context.timerService().registerEventTimeTimer(until);
    }
  }
}
