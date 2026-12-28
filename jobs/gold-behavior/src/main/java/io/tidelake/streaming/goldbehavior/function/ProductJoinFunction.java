package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.Attribution;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.OrderState;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.Units;
import io.tidelake.streaming.goldbehavior.rule.CategoryActivity;
import io.tidelake.streaming.goldbehavior.rule.OrderFacts;
import io.tidelake.streaming.goldbehavior.rule.ProductVersions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * 이벤트·주문(입력 1)에 그 시각의 상품 판(입력 2)을 붙여 구간·카테고리의 몫을 낸다(ENRICH-R2~R9). 판정과 몫 계산은 rule에 두고 여기서는 상태와 타이머만
 * 다룬다.
 *
 * <p>키는 (상품, 분산 번호)다. 이벤트와 주문은 각자의 분산 번호로 나뉘고 판은 모든 번호에 복제되어 온다. 상품 하나에 이벤트가 몰려도 여러 병렬 작업으로 나뉜다
 * (ENRICHOPS-R2).
 *
 * <p>상태(키마다)와 지우는 때:
 *
 * <ul>
 *   <li>versions: 판의 목록. 워터마크 − 구간 − 허용 기간 − 순서 어긋남 허용보다 앞선 판은 lsn이 가장 큰 하나만 남긴다
 *   <li>buffer: 시각(마이크로초) → 그 시각의 몫(가격을 곱하기 전). 늦게 온 판으로 고칠 때 쓴다. 시각 + 보정 기간 + 순서 어긋남 허용에 지운다
 *   <li>orders: order_id → 반영한 레코드. 다음 레코드가 오면 앞선 몫을 뺀다. 주문 시각이 속한 구간의 기한에 지운다
 * </ul>
 *
 * <p>워터마크는 이벤트 입력에서만 온다(CDC 입력은 언제나 유휴다). 워터마크는 상태를 지우고 늦은 입력을 가리는 데만 쓰고, 값은 도착 순서와
 * 무관하다(ENRICH-R6). 타이머는 분 단위로 묶어 건다.
 */
public final class ProductJoinFunction
    extends KeyedCoProcessFunction<Tuple2<String, Integer>, Fact, KeyedVersion, Attribution> {
  private static final long serialVersionUID = 1L;
  private static final long TIMER_GRANULARITY_MS = 60_000;

  private final Limits limits;
  private final Duration correction;
  private transient ListState<ProductVersion> versions;
  private transient MapState<Long, Units> buffer;
  private transient MapState<String, OrderState> orders;
  private transient Counter lateVersions;
  private transient Counter lateOrderChanges;

  /**
   * @param correction 보정 기간. 판이 이만큼 늦게 와도 앞서 낸 몫을 고친다(ENRICH-R7)
   */
  public ProductJoinFunction(Limits limits, Duration correction) {
    this.limits = limits;
    this.correction = correction;
  }

  @Override
  public void open(OpenContext context) {
    versions =
        getRuntimeContext()
            .getListState(new ListStateDescriptor<>("versions", GoldTypes.PRODUCT_VERSION));
    buffer =
        getRuntimeContext()
            .getMapState(new MapStateDescriptor<>("buffer", Types.LONG, GoldTypes.UNITS));
    orders =
        getRuntimeContext()
            .getMapState(new MapStateDescriptor<>("orders", Types.STRING, GoldTypes.ORDER_STATE));
    lateVersions = getRuntimeContext().getMetricGroup().counter("late_versions");
    lateOrderChanges = getRuntimeContext().getMetricGroup().counter("late_order_changes");
  }

  @Override
  public void processElement1(Fact fact, Context context, Collector<Attribution> out)
      throws Exception {
    if (fact.order() == null) {
      record(fact.atUs(), fact.units(), context, out);
      return;
    }
    TimerService timers = context.timerService();
    long expiresAt = OrderFacts.expiresAt(fact.atUs(), limits);
    if (timers.currentWatermark() >= expiresAt) {
      // 구간의 기한이 지났다. 뒤 집계의 상태도 지워져 고칠 수 없다(ENRICH-R8).
      lateOrderChanges.inc();
      return;
    }
    String orderId = fact.order().orderId();
    Optional<OrderFacts.Applied> applied =
        OrderFacts.apply(orders.get(orderId), fact.order(), fact.atUs());
    if (applied.isEmpty()) {
      return;
    }
    orders.put(orderId, applied.get().next());
    timers.registerEventTimeTimer(roundUp(expiresAt));
    for (OrderFacts.TimedUnits delta : applied.get().deltas()) {
      record(delta.atUs(), delta.units(), context, out);
    }
  }

  /** 시각 atUs의 몫을 지금 알려진 판으로 내고, 보정 기간 안이면 버퍼에 더한다. */
  private void record(long atUs, Units units, Context context, Collector<Attribution> out)
      throws Exception {
    int bucket = context.getCurrentKey().f1;
    out.collect(CategoryActivity.attribute(atUs, bucket, units, known(), limits.window()));
    long expiresAt = CategoryActivity.bufferExpiresAt(atUs, limits, correction);
    TimerService timers = context.timerService();
    if (timers.currentWatermark() >= expiresAt) {
      return;
    }
    Units before = buffer.get(atUs);
    Units merged = before == null ? units : CategoryActivity.merge(before, units);
    if (CategoryActivity.isZero(merged)) {
      buffer.remove(atUs);
    } else {
      buffer.put(atUs, merged);
    }
    timers.registerEventTimeTimer(roundUp(expiresAt));
  }

  @Override
  public void processElement2(KeyedVersion keyed, Context context, Collector<Attribution> out)
      throws Exception {
    ProductVersion version = keyed.version();
    List<ProductVersion> before = known();
    if (ProductVersions.contains(before, version.sourceLsn())) {
      return;
    }
    List<ProductVersion> after = ProductVersions.add(before, version);
    long watermark = context.timerService().currentWatermark();
    int bucket = context.getCurrentKey().f1;
    if (bucket == 0 && ProductVersions.isLate(version, watermark, limits, correction)) {
      // 기한이 지난 시각의 몫은 버퍼에서 지워져 고치지 못한다(ENRICH-R7). 판은 분산 번호마다 복제되어 오므로 번호 0의 복제본에서만 센다.
      lateVersions.inc();
    }
    for (Map.Entry<Long, Units> entry : buffer.entries()) {
      long atUs = entry.getKey();
      boolean expired = watermark >= CategoryActivity.bufferExpiresAt(atUs, limits, correction);
      if (expired || !CategoryActivity.changesAt(before, after, atUs)) {
        continue;
      }
      // 옛 판의 몫을 빼고 새 판의 몫을 더한다. 카테고리가 바뀌면 옛 행의 건수가 준다(ENRICH-R6).
      Units units = entry.getValue();
      out.collect(
          CategoryActivity.attribute(
              atUs, bucket, CategoryActivity.negate(units), before, limits.window()));
      out.collect(CategoryActivity.attribute(atUs, bucket, units, after, limits.window()));
    }
    versions.update(after);
    context
        .timerService()
        .registerEventTimeTimer(roundUp(ProductVersions.oldAtMs(version, limits)));
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<Attribution> out)
      throws Exception {
    // 기한(ENRICH-R9)은 타이머 시각으로 가린다. 워터마크가 더 나아가 있어도 같은 시각의 타이머는 같은 것을 지운다.
    List<Long> expiredTimes = new ArrayList<>();
    for (Long atUs : buffer.keys()) {
      if (CategoryActivity.bufferExpiresAt(atUs, limits, correction) <= timestamp) {
        expiredTimes.add(atUs);
      }
    }
    for (Long atUs : expiredTimes) {
      buffer.remove(atUs);
    }
    List<String> expiredOrders = new ArrayList<>();
    for (Map.Entry<String, OrderState> entry : orders.entries()) {
      if (OrderFacts.expiresAt(entry.getValue().atUs(), limits) <= timestamp) {
        expiredOrders.add(entry.getKey());
      }
    }
    for (String orderId : expiredOrders) {
      orders.remove(orderId);
    }
    versions.update(ProductVersions.trim(known(), ProductVersions.trimBeforeUs(timestamp, limits)));
  }

  private List<ProductVersion> known() throws Exception {
    List<ProductVersion> known = new ArrayList<>();
    Iterable<ProductVersion> stored = versions.get();
    if (stored != null) {
      stored.forEach(known::add);
    }
    return known;
  }

  /** 타이머를 분 단위로 묶는다. 올림이라 기한보다 먼저 울리지 않는다. */
  private static long roundUp(long timestampMs) {
    return Math.floorDiv(timestampMs + TIMER_GRANULARITY_MS - 1, TIMER_GRANULARITY_MS)
        * TIMER_GRANULARITY_MS;
  }
}
