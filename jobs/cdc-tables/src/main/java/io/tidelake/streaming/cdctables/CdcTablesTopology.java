package io.tidelake.streaming.cdctables;

import io.tidelake.streaming.cdctables.function.DecodeFunction;
import io.tidelake.streaming.cdctables.function.LatestChangeFunction;
import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.connectors.IcebergTables;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;

/**
 * 원천 테이블 하나의 변경 레코드를 읽어 bronze에 그대로 쌓고 silver에 키마다 최신 값 하나를 둔다. 테이블마다 한 번씩 부르고, 나온 격리 스트림은 모아서 격리
 * sink 하나로 보낸다. 로직은 없다.
 */
final class CdcTablesTopology {
  static final String JOB = "cdc-tables";
  // 세이브포인트 복원이 이 값에 묶인다. 한번 정하면 바꾸지 않는다.
  static final String DLQ_UID = "cdc-dlq";

  private CdcTablesTopology() {}

  /** 준비한 뒤 카탈로그에 있는 두 테이블의 스키마. 잡이 쓰는 행의 컬럼 순서가 이것을 따른다. */
  record Schemas(Schema bronze, Schema silver) {}

  /**
   * 원천 테이블 하나의 bronze와 silver 테이블을 준비하고, 카탈로그에 있는 스키마를 돌려준다. 테이블이 없으면 만들고, 있으면 계약에 더해진 null 허용 컬럼을
   * 끝에 더한다(CDCOPS-R7). 더한 컬럼은 테이블의 끝에 붙어 계약의 필드 순서와 달라지므로, 행은 계약이 아니라 돌려준 스키마의 컬럼 순서로 만든다(Iceberg
   * sink가 순서까지 맞춰 받는다).
   */
  static Schemas prepare(Catalog catalog, CdcTable table) {
    Schema bronze = table.bronzeSchema();
    Schema silver = table.silverSchema();
    IcebergTables.ensure(
        catalog, table.bronzeIdentifier(), bronze, CdcTable.bronzePartitionSpec(bronze));
    IcebergTables.ensure(catalog, table.silverIdentifier(), silver, CdcTable.silverPartitionSpec());
    return new Schemas(
        IcebergTables.addMissingColumns(catalog, table.bronzeIdentifier(), bronze),
        IcebergTables.addMissingColumns(catalog, table.silverIdentifier(), silver));
  }

  /** 세이브포인트 복원이 uid에 묶인다. 테이블 이름으로 만들고 한번 정하면 바꾸지 않는다. */
  static String uid(CdcTable table, String role) {
    return "cdc-" + table.table() + "-" + role;
  }

  /** 행의 자리가 아니라 이름으로 기본 키를 찾는다. 계약의 필드 순서가 바뀌어도 같은 키를 쓴다. */
  private static final class PrimaryKey implements KeySelector<RowData, String> {
    private static final long serialVersionUID = 1L;
    // 키 값에 나올 수 없는 구분 문자. 컬럼이 둘 이상인 키의 값이 이어 붙어 겹치지 않게 한다.
    private static final String SEPARATOR = "\u001f";
    // List는 직렬화 가능한 타입이 아니라서 배열로 둔다(FieldGetter는 Serializable이다).
    private final RowData.FieldGetter[] getters;

    PrimaryKey(RowType rowType, List<String> columns) {
      List<RowData.FieldGetter> found = new ArrayList<>();
      for (String column : columns) {
        int index = rowType.getFieldIndex(column);
        found.add(RowData.createFieldGetter(rowType.getTypeAt(index), index));
      }
      this.getters = found.toArray(new RowData.FieldGetter[0]);
    }

    @Override
    public String getKey(RowData row) {
      StringBuilder key = new StringBuilder();
      for (RowData.FieldGetter getter : getters) {
        if (!key.isEmpty()) {
          key.append(SEPARATOR);
        }
        key.append(getter.getFieldOrNull(row));
      }
      return key.toString();
    }
  }

  /**
   * 값을 읽어 격리하지 않은 레코드마다 bronze에 한 행을 추가하고(BRONZE-R10), 키마다 나중 위치의 변경만 남겨 silver에 키로 고쳐 쓰거나
   * 지운다(CDC-R7). 해독할 수 없거나 규칙을 어긴 레코드의 격리 스트림을 돌려준다(CDCOPS-R1, R2). 격리 스트림은 {@link #quarantine}으로
   * 보낸다.
   *
   * <p>재시작 때 결과가 같은 이유: 읽은 위치와 키별 위치 상태, 두 테이블의 커밋이 같은 체크포인트에 묶인다. bronze는 체크포인트가 끝난 뒤에 한 번 커밋하고
   * 커밋한 체크포인트 번호를 스냅숏에 남겨 같은 체크포인트를 다시 커밋하지 않는다. silver는 다시 읽은 변경이 같은 키를 같은 값으로 고쳐 쓴다.
   */
  static DataStream<byte[]> build(
      CdcTable table,
      DataStream<RowData> messages,
      DecodeFunction decode,
      RowType silverType,
      TableLoader bronze,
      TableLoader silver) {
    SingleOutputStreamOperator<RowData> records =
        messages.process(decode).uid(uid(table, "decode")).name("decode-" + table.table());
    // 원천 테이블의 변경은 이벤트보다 훨씬 적다. 쓰는 작업을 하나로 두어 작은 파일을 줄인다.
    FlinkSink.forRowData(records)
        .tableLoader(bronze)
        .writeParallelism(1)
        .uidPrefix(uid(table, "bronze-sink"))
        .append();
    DataStream<RowData> latest =
        records
            .getSideOutput(decode.silver())
            .keyBy(new PrimaryKey(silverType, table.primaryKey()), Types.STRING)
            .process(new LatestChangeFunction(silverType, CdcTable.SOURCE_LSN))
            .uid(uid(table, "latest"))
            .name("latest-" + table.table());
    // 키(테이블의 식별자 필드)로 고쳐 쓴다. 같은 키가 한 작업으로 가야 하므로 쓰는 병렬도는 1이다.
    FlinkSink.forRowData(latest)
        .tableLoader(silver)
        .upsert(true)
        .writeParallelism(1)
        .uidPrefix(uid(table, "silver-sink"))
        .append();
    return records.getSideOutput(DecodeFunction.QUARANTINE);
  }

  /**
   * 테이블마다 나온 격리 스트림을 합쳐 격리 sink 하나로 보낸다(CDCOPS-R1, R2). 생산자를 테이블마다 두면 TaskManager(CPU 0.4코어)에 Kafka
   * 클라이언트가 테이블 수만큼 생긴다. 격리 쪽은 적어도 한 번이다(sink를 만든 쪽의 설명 참고).
   */
  static void quarantine(List<DataStream<byte[]>> streams, Sink<byte[]> dlq) {
    DataStream<byte[]> all = streams.get(0);
    for (DataStream<byte[]> next : streams.subList(1, streams.size())) {
      all = all.union(next);
    }
    all.sinkTo(dlq).uid(DLQ_UID).name("dlq");
  }
}
