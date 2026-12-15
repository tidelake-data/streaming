package io.tidelake.streaming.silverbehavior;

import io.tidelake.streaming.serialization.SchemaSourceFactory;
import io.tidelake.streaming.silverbehavior.function.DedupFunction;
import io.tidelake.streaming.silverbehavior.function.EventIdKey;
import io.tidelake.streaming.silverbehavior.function.JudgeFunction;
import io.tidelake.streaming.silverbehavior.function.RowLayout;
import io.tidelake.streaming.silverbehavior.model.Limits;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.StreamingStartingStrategy;

/** bronze의 행을 판정하고 중복을 걸러 silver 테이블에 쌓는다. 걸러 낸 것은 격리 토픽으로 보낸다. 로직은 없다. */
final class SilverBehaviorTopology {
  static final String JOB = "silver-behavior";
  static final TableIdentifier BRONZE_TABLE = TableIdentifier.of("bronze", "behavior_events");
  static final TableIdentifier SILVER_TABLE = TableIdentifier.of("silver", "behavior_events");
  // 세이브포인트 복원이 이 값들에 묶인다. 한번 정하면 바꾸지 않는다.
  static final String SOURCE_UID = "silver-behavior-source";
  static final String JUDGE_UID = "silver-behavior-judge";
  static final String DEDUP_UID = "silver-behavior-dedup";
  static final String DLQ_UID = "silver-behavior-dlq";
  static final String SINK_UID_PREFIX = "silver-behavior-sink";
  // 도착 시각 컬럼. 워터마크를 여기서 만든다.
  private static final String ARRIVAL_COLUMN = "kafka_timestamp";

  /** 판정과 격리에 필요한 것: 레지스트리 조회, 기간, bronze 행의 원본 토픽, 격리 토픽. */
  record Settings(
      SchemaSourceFactory schemas, Limits limits, String sourceTopic, String dlqTopic) {}

  private SilverBehaviorTopology() {}

  /**
   * bronze 테이블을 처음부터 읽고 새 스냅숏을 이어 읽는 source(SILVER-R1).
   *
   * <p>워터마크는 도착 시각(kafka_timestamp)에서 만든다: 읽는 파일 묶음의 그 컬럼 최솟값이 워터마크가 되고, 묶음은 그 값의 순서로 배정된다. 발생 시각으로
   * 만들지 않는 이유는 클라이언트가 보낸 값이라 미래 시각 하나가 워터마크를 밀어 올릴 수 있기 때문이다(메인 레포 설계 004의 실측 결과). 워터마크는 중복 판정 상태를
   * 지우는 데만 쓰고 격리 판정에는 쓰지 않는다.
   */
  static IcebergSource<RowData> source(TableLoader bronze, Duration monitorInterval) {
    return IcebergSource.forRowData()
        .tableLoader(bronze)
        .streaming(true)
        .streamingStartingStrategy(StreamingStartingStrategy.TABLE_SCAN_THEN_INCREMENTAL)
        .monitorInterval(monitorInterval)
        .watermarkColumn(ARRIVAL_COLUMN)
        .build();
  }

  static DataStream<RowData> read(
      StreamExecutionEnvironment env, IcebergSource<RowData> source, RowType bronzeType) {
    // 워터마크는 source가 낸다. 레코드에서 다시 만들지 않는다.
    return env.fromSource(
            source, WatermarkStrategy.noWatermarks(), "bronze", InternalTypeInfo.of(bronzeType))
        .uid(SOURCE_UID);
  }

  /**
   * 판정 → 중복 제거 → 적재를 잇는다.
   *
   * <p>재시작 때 silver에 중복이 생기지 않는 방식(SILVER-R7): bronze를 읽은 위치와 중복 판정 상태, Iceberg 커밋이 같은 체크포인트에 묶인다.
   * 데이터 파일은 체크포인트 사이에 쓰고 테이블에는 체크포인트가 끝난 뒤에 커밋하며, 커밋한 체크포인트 번호를 스냅숏에 남겨 복구 뒤에 같은 것을 다시 커밋하지 않는다. 격리
   * 쪽은 적어도 한 번이다(sink를 만든 쪽의 설명 참고).
   */
  static void build(
      DataStream<RowData> bronzeRows,
      RowType bronzeType,
      RowType silverType,
      Settings settings,
      TableLoader silverTable,
      Sink<byte[]> dlq) {
    RowLayout layout = RowLayout.of(bronzeType, silverType);
    SingleOutputStreamOperator<RowData> accepted =
        bronzeRows
            .process(
                new JudgeFunction(
                    settings.schemas(),
                    layout,
                    silverType,
                    settings.limits(),
                    new JudgeFunction.Route(settings.sourceTopic(), settings.dlqTopic(), JOB)))
            .uid(JUDGE_UID)
            .name("judge");
    accepted.getSideOutput(JudgeFunction.QUARANTINE).sinkTo(dlq).uid(DLQ_UID).name("dlq");
    SingleOutputStreamOperator<RowData> unique =
        accepted
            .keyBy(new EventIdKey(layout), Types.STRING)
            .process(new DedupFunction(layout, settings.limits()), InternalTypeInfo.of(silverType))
            .uid(DEDUP_UID)
            .name("dedup");
    FlinkSink.forRowData(unique)
        .tableLoader(silverTable)
        .writeParallelism(1)
        .uidPrefix(SINK_UID_PREFIX)
        .append();
  }
}
