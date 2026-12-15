package io.tidelake.streaming.bronzebehavior;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;

/** source에서 받은 행을 bronze 테이블에 그대로 쌓는다. 로직은 없다. */
final class BronzeBehaviorTopology {
  // 세이브포인트 복원이 이 값에 묶인다. 한번 정하면 바꾸지 않는다.
  static final String SINK_UID_PREFIX = "bronze-behavior-sink";

  private BronzeBehaviorTopology() {}

  /**
   * 행을 Iceberg 테이블에 추가한다.
   *
   * <p>재시작 때 중복이 생기지 않는 방식: 데이터 파일은 체크포인트 사이에 쓰고, 테이블에는 체크포인트가 끝난 뒤에 한 번에 커밋한다. 커밋한 체크포인트 번호를 스냅숏에
   * 남겨, 복구한 뒤 같은 체크포인트를 다시 커밋하지 않는다.
   */
  static void build(DataStream<RowData> events, TableLoader tableLoader, int writeParallelism) {
    FlinkSink.forRowData(events)
        .tableLoader(tableLoader)
        .writeParallelism(writeParallelism)
        .uidPrefix(SINK_UID_PREFIX)
        .append();
  }
}
