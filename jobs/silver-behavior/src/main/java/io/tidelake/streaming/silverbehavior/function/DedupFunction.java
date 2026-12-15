package io.tidelake.streaming.silverbehavior.function;

import io.tidelake.streaming.silverbehavior.model.Limits;
import io.tidelake.streaming.silverbehavior.rule.DedupRetention;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

/**
 * 같은 event_id가 여러 번 오면 처음 것만 내보낸다(SILVER-R2).
 *
 * <p>상태: 키(event_id)마다 "봤다"는 표시 하나. 끝없이 자라지 않게 {@link DedupRetention}이 정한 시각에 이벤트 시간 타이머로
 * 지운다(SILVER-R6). 처리 시간 기준의 TTL을 쓰지 않는 이유: 다시 처리하는 속도에 따라 결과가 달라진다.
 */
public final class DedupFunction extends KeyedProcessFunction<String, RowData, RowData> {
  private static final long serialVersionUID = 1L;

  private final RowLayout layout;
  private final Limits limits;
  private transient ValueState<Boolean> seen;
  private transient Counter duplicates;

  public DedupFunction(RowLayout layout, Limits limits) {
    this.layout = layout;
    this.limits = limits;
  }

  @Override
  public void open(OpenContext context) {
    seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Types.BOOLEAN));
    duplicates = getRuntimeContext().getMetricGroup().counter("duplicates");
  }

  @Override
  public void processElement(RowData silverRow, Context context, Collector<RowData> out)
      throws Exception {
    if (seen.value() != null) {
      // 중복은 격리하지 않고 버린다. 불량이 아니라 같은 이벤트가 다시 온 것이다. 지표로만 센다.
      duplicates.inc();
      return;
    }
    seen.update(true);
    // 처음 것의 발생 시각으로만 건다. 중복이 와도 기간을 늘리지 않는다.
    context
        .timerService()
        .registerEventTimeTimer(
            DedupRetention.expiresAt(layout.occurredAt(silverRow), limits).toEpochMilli());
    out.collect(silverRow);
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<RowData> out) {
    seen.clear();
  }
}
