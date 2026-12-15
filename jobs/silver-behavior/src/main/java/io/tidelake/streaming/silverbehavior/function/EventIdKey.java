package io.tidelake.streaming.silverbehavior.function;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.table.data.RowData;

/**
 * 중복 판정의 키(event_id).
 *
 * <p>키 쏠림: event_id는 이벤트마다 다른 UUID라 고르게 퍼진다. 따로 대응할 것이 없다.
 */
public final class EventIdKey implements KeySelector<RowData, String> {
  private static final long serialVersionUID = 1L;

  private final RowLayout layout;

  public EventIdKey(RowLayout layout) {
    this.layout = layout;
  }

  @Override
  public String getKey(RowData silverRow) {
    return layout.eventId(silverRow);
  }
}
