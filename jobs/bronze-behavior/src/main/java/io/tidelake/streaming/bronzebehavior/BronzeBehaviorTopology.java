package io.tidelake.streaming.bronzebehavior;

import io.tidelake.streaming.bronzebehavior.function.DecodeFunction;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;

/** source에서 받은 메시지를 읽어 bronze 테이블에 그대로 쌓고, 읽지 못한 것은 격리 토픽으로 보낸다. 로직은 없다. */
final class BronzeBehaviorTopology {
  static final String JOB = "bronze-behavior";
  static final TableIdentifier TABLE = TableIdentifier.of("bronze", "behavior_events");
  // 세이브포인트 복원이 이 값들에 묶인다. 한번 정하면 바꾸지 않는다.
  static final String DECODE_UID = "bronze-behavior-decode";
  static final String DLQ_UID = "bronze-behavior-dlq";
  static final String SINK_UID_PREFIX = "bronze-behavior-sink";

  private BronzeBehaviorTopology() {}

  /**
   * 읽은 행을 Iceberg 테이블에 추가하고 읽지 못한 메시지를 격리 sink로 보낸다(BRONZE-R6).
   *
   * <p>재시작 때 테이블에 중복이 생기지 않는 방식: 데이터 파일은 체크포인트 사이에 쓰고, 테이블에는 체크포인트가 끝난 뒤에 한 번에 커밋한다. 커밋한 체크포인트 번호를
   * 스냅숏에 남겨, 복구한 뒤 같은 체크포인트를 다시 커밋하지 않는다. 격리 쪽은 적어도 한 번이다(sink를 만든 쪽의 설명 참고).
   */
  static void build(
      DataStream<RowData> messages,
      DecodeFunction decode,
      TableLoader tableLoader,
      Sink<byte[]> dlq,
      int writeParallelism) {
    SingleOutputStreamOperator<RowData> events =
        messages.process(decode).uid(DECODE_UID).name("decode");
    events.getSideOutput(DecodeFunction.QUARANTINE).sinkTo(dlq).uid(DLQ_UID).name("dlq");
    FlinkSink.forRowData(events)
        .tableLoader(tableLoader)
        .writeParallelism(writeParallelism)
        .uidPrefix(SINK_UID_PREFIX)
        .append();
  }
}
