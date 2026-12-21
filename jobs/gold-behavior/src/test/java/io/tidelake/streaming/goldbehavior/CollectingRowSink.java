package io.tidelake.streaming.goldbehavior;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;

/**
 * ClickHouse 대신 쓰는 sink. 받은 행을 테이블 이름별로 JVM 안에 모은다(미니 클러스터는 같은 JVM에서 돈다).
 *
 * <p>행은 받는 즉시 컬럼 순서의 값 목록으로 바꿔 둔다. 문자열은 String, 시각은 UTC 밀리초다.
 */
public final class CollectingRowSink implements Sink<RowData> {
  private static final long serialVersionUID = 1L;
  private static final Map<String, Queue<List<Object>>> RECEIVED = new ConcurrentHashMap<>();

  private final String table;
  private final RowType rowType;

  public CollectingRowSink(String table, RowType rowType) {
    this.table = table;
    this.rowType = rowType;
  }

  public static void clear() {
    RECEIVED.clear();
  }

  public static List<List<Object>> received(String table) {
    return List.copyOf(RECEIVED.getOrDefault(table, new ConcurrentLinkedQueue<>()));
  }

  @Override
  public SinkWriter<RowData> createWriter(WriterInitContext context) {
    List<RowData.FieldGetter> getters = new ArrayList<>();
    for (int i = 0; i < rowType.getFieldCount(); i++) {
      getters.add(RowData.createFieldGetter(rowType.getTypeAt(i), i));
    }
    return new SinkWriter<>() {
      @Override
      public void write(RowData element, Context context) {
        List<Object> values = new ArrayList<>();
        for (RowData.FieldGetter getter : getters) {
          values.add(plain(getter.getFieldOrNull(element)));
        }
        RECEIVED
            .computeIfAbsent(table, name -> new ConcurrentLinkedQueue<>())
            .add(Collections.unmodifiableList(values));
      }

      @Override
      public void flush(boolean endOfInput) {
        // 받은 즉시 모으므로 미룰 것이 없다.
      }

      @Override
      public void close() {
        // 닫을 자원이 없다.
      }
    };
  }

  private static Object plain(Object value) {
    if (value instanceof StringData text) {
      return text.toString();
    }
    if (value instanceof TimestampData time) {
      return time.getMillisecond();
    }
    return value;
  }
}
