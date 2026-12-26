package io.tidelake.streaming.connectors;

import java.time.Instant;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;

/**
 * 아직 읽지 않은 Kafka 메시지 한 건의 행 형식. source가 이 형식으로 내보내고 잡의 해독 연산자가 읽는다.
 *
 * <p>값을 source에서 바로 해독하지 않는 이유: source의 역직렬화는 출력이 하나라 읽지 못한 메시지를 격리 쪽으로 보낼 수 없다(BRONZE-R6).
 */
public final class RawMessage {
  private static final int KEY = 0;
  private static final int VALUE = 1;
  private static final int PARTITION = 2;
  private static final int OFFSET = 3;
  private static final int TIMESTAMP = 4;

  /** 키와 값은 없을 수 있다. 나머지는 Kafka가 항상 준다. */
  public static final RowType ROW_TYPE =
      RowType.of(
          new LogicalType[] {
            new VarBinaryType(VarBinaryType.MAX_LENGTH),
            new VarBinaryType(VarBinaryType.MAX_LENGTH),
            new IntType(false),
            new BigIntType(false),
            new BigIntType(false)
          },
          new String[] {"key", "value", "partition", "offset", "timestamp"});

  private RawMessage() {}

  public static RowData toRow(
      byte[] key, byte[] value, int partition, long offset, Instant timestamp) {
    return GenericRowData.of(key, value, partition, offset, timestamp.toEpochMilli());
  }

  /** 없으면 null이다. Kafka의 키와 값이 그렇게 온다. */
  public static byte[] key(RowData row) {
    return row.isNullAt(KEY) ? null : row.getBinary(KEY);
  }

  public static byte[] value(RowData row) {
    return row.isNullAt(VALUE) ? null : row.getBinary(VALUE);
  }

  public static int partition(RowData row) {
    return row.getInt(PARTITION);
  }

  public static long offset(RowData row) {
    return row.getLong(OFFSET);
  }

  public static Instant timestamp(RowData row) {
    return Instant.ofEpochMilli(row.getLong(TIMESTAMP));
  }
}
