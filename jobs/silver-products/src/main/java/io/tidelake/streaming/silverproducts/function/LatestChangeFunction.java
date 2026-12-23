package io.tidelake.streaming.silverproducts.function;

import io.tidelake.streaming.silverproducts.rule.ProductChanges;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

/**
 * 상품마다 가장 나중 위치의 변경만 통과시킨다(CDC-R7). 커넥터가 다시 뜨면 같은 변경이 또 오고, 그 사이에 더 새 변경이 반영돼 있을 수 있다.
 *
 * <p>상태는 상품마다 수 하나다. 지우지 않는다. 삭제된 상품의 상태를 지우면 뒤늦게 다시 온 옛 변경이 그 상품을 되살린다.
 */
public final class LatestChangeFunction extends KeyedProcessFunction<String, RowData, RowData>
    implements ResultTypeQueryable<RowData> {
  private static final long serialVersionUID = 1L;

  private final RowType rowType;
  private final int lsnIndex;
  private transient ValueState<Long> applied;
  private transient Counter stale;

  public LatestChangeFunction(RowType rowType, String lsnColumn) {
    this.rowType = rowType;
    this.lsnIndex = rowType.getFieldIndex(lsnColumn);
  }

  @Override
  public void open(OpenContext context) {
    applied = getRuntimeContext().getState(new ValueStateDescriptor<>("applied-lsn", Types.LONG));
    stale = getRuntimeContext().getMetricGroup().counter("staleChanges");
  }

  @Override
  public void processElement(RowData change, Context context, Collector<RowData> out)
      throws Exception {
    long lsn = change.getLong(lsnIndex);
    if (!ProductChanges.supersedes(lsn, applied.value())) {
      stale.inc();
      return;
    }
    applied.update(lsn);
    out.collect(change);
  }

  @Override
  public TypeInformation<RowData> getProducedType() {
    return InternalTypeInfo.of(rowType);
  }
}
