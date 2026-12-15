package io.tidelake.streaming.bronzebehavior.function;

import java.time.Instant;
import java.util.List;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

/** 컬럼 순서의 값 목록을 Flink의 행으로 감싼다. 값은 바꾸지 않고 Flink의 내부 표현으로만 옮긴다. */
public final class RowDataConverter {
  private RowDataConverter() {}

  public static RowData toRowData(List<Object> values) {
    GenericRowData row = new GenericRowData(values.size());
    for (int i = 0; i < values.size(); i++) {
      row.setField(i, internal(values.get(i)));
    }
    return row;
  }

  private static Object internal(Object value) {
    if (value instanceof String text) {
      return StringData.fromString(text);
    }
    if (value instanceof Instant instant) {
      return TimestampData.fromInstant(instant);
    }
    return value;
  }
}
