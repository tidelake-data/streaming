package io.tidelake.streaming.connectors;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/** 격리 토픽 대신 쓰는 sink. 받은 값을 JVM 안에 모은다(미니 클러스터는 같은 JVM에서 돈다). */
public final class CollectingDlqSink implements Sink<byte[]> {
  private static final long serialVersionUID = 1L;
  private static final Queue<byte[]> RECEIVED = new ConcurrentLinkedQueue<>();

  public static void clear() {
    RECEIVED.clear();
  }

  public static List<byte[]> received() {
    return List.copyOf(RECEIVED);
  }

  @Override
  public SinkWriter<byte[]> createWriter(WriterInitContext context) {
    return new SinkWriter<>() {
      @Override
      public void write(byte[] element, Context context) {
        RECEIVED.add(element);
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
}
