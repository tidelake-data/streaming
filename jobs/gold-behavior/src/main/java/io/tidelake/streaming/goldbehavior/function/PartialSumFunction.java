package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.WindowKey;
import io.tidelake.streaming.goldbehavior.rule.Windows;
import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.function.SerializableFunction;

/**
 * 구간 집계의 1차: 분산 번호를 붙인 키로 묶어 부분 합을 모으고 주기마다 내보낸 뒤 비운다.
 *
 * <p>쏠림 대응(GOLD-R9): 원시 이벤트는 이 연산자가 받는다. 키에 분산 번호가 붙어 있어 상품 하나의 이벤트가 여러 병렬 작업으로 나뉘고, 원래 키로 묶는 2차는
 * 주기마다 번호 수만큼의 부분 합만 받는다.
 *
 * <p>상태: 키마다 아직 내보내지 않은 부분 합 하나. 주기(처리 시간)마다 비우므로 쌓이지 않는다. 처리 시간은 언제 내보낼지만 정하고, 값은 더하기라 나누는 자리와
 * 무관하다(GOLD-R7).
 *
 * <p>구간의 기한(GOLD-R8)에 이벤트 시간 타이머로도 내보낸다. 워터마크는 타이머가 울린 뒤에 다음 연산자로 넘어가므로, 2차가 그 구간의 상태를 지우기 전에 마지막
 * 부분 합이 먼저 닿는다. 기한이 지난 구간의 이벤트는 반영하지 않고 지표로 센다(2차의 지워진 상태를 작은 값으로 다시 만들지 않게).
 */
public final class PartialSumFunction<K extends WindowKey, A>
    extends KeyedProcessFunction<Tuple2<K, Integer>, BehaviorEvent, Tuple2<K, A>> {
  private static final long serialVersionUID = 1L;

  private final SerializableFunction<BehaviorEvent, A> single;
  private final ReduceFunction<A> merge;
  private final TypeInformation<A> sumType;
  private final Limits limits;
  private final long flushIntervalMs;
  private transient ValueState<A> partial;
  private transient Counter expired;

  /**
   * @param single 이벤트 하나의 몫
   * @param merge 두 합을 더하는 방법
   * @param flushInterval 부분 합을 내보내는 주기(처리 시간)
   */
  public PartialSumFunction(
      SerializableFunction<BehaviorEvent, A> single,
      ReduceFunction<A> merge,
      TypeInformation<A> sumType,
      Limits limits,
      Duration flushInterval) {
    this.single = single;
    this.merge = merge;
    this.sumType = sumType;
    this.limits = limits;
    this.flushIntervalMs = flushInterval.toMillis();
  }

  @Override
  public void open(OpenContext context) {
    partial = getRuntimeContext().getState(new ValueStateDescriptor<>("partial", sumType));
    expired = getRuntimeContext().getMetricGroup().counter("expired");
  }

  @Override
  public void processElement(BehaviorEvent event, Context context, Collector<Tuple2<K, A>> out)
      throws Exception {
    TimerService timers = context.timerService();
    long expiresAt = Windows.expiresAt(context.getCurrentKey().f0.windowStartMs(), limits);
    if (timers.currentWatermark() >= expiresAt) {
      expired.inc();
      return;
    }
    A before = partial.value();
    A mine = single.apply(event);
    partial.update(before == null ? mine : merge.reduce(before, mine));
    if (before == null) {
      timers.registerProcessingTimeTimer(timers.currentProcessingTime() + flushIntervalMs);
      timers.registerEventTimeTimer(expiresAt);
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Tuple2<K, A>> out)
      throws Exception {
    A sum = partial.value();
    if (sum == null) {
      // 다른 타이머가 먼저 내보냈다.
      return;
    }
    K key = context.getCurrentKey().f0;
    out.collect(Tuple2.of(key, sum));
    partial.clear();
    if (context.timeDomain() == TimeDomain.PROCESSING_TIME) {
      // 부분 합이 없는 동안에는 타이머를 남기지 않는다. 다음 이벤트가 다시 건다.
      context.timerService().deleteEventTimeTimer(Windows.expiresAt(key.windowStartMs(), limits));
    }
  }
}
