package io.tidelake.streaming.cdctables.function;

import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.cdctables.rule.ChangeRecords;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.SchemaSource;
import io.tidelake.streaming.serialization.SchemaSourceFactory;
import java.time.Instant;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * 메시지 값을 등록된 스키마로 읽어 두 가지 행을 낸다. 주 출력은 bronze의 행(레코드마다 하나, BRONZE-R10)이고, 곁 출력은 silver의 행이다(삭제는 행의
 * 종류를 삭제로 표시한다, CDC-R7).
 *
 * <p>읽지 못한 값은 잡을 실패시킨다. 이 토픽에 쓰는 것은 계약의 스키마로만 쓰는 커넥터 하나라서, 읽지 못하는 값은 건너뛸 일이 아니라 고칠 일이다(격리는 메인 레포
 * 6단계의 셋째 변경). 값이 없는 메시지(삭제 뒤의 빈 표시)는 버린다.
 */
public final class DecodeFunction extends ProcessFunction<RowData, RowData>
    implements ResultTypeQueryable<RowData> {
  private static final long serialVersionUID = 1L;

  private final SchemaSourceFactory schemaSourceFactory;
  private final CdcTable table;
  private final RowType bronzeType;
  private final OutputTag<RowData> silver;
  // 레지스트리 클라이언트와 해석한 스키마는 직렬화할 수 없다. 작업 노드에서 open() 때 만든다.
  private transient SchemaSource schemas;
  private transient Schema reader;

  public DecodeFunction(
      SchemaSourceFactory schemaSourceFactory,
      CdcTable table,
      RowType bronzeType,
      RowType silverType) {
    this.schemaSourceFactory = schemaSourceFactory;
    this.table = table;
    this.bronzeType = bronzeType;
    this.silver = new OutputTag<>("silver", InternalTypeInfo.of(silverType));
  }

  /** silver의 행이 나가는 곁 출력. */
  public OutputTag<RowData> silver() {
    return silver;
  }

  @Override
  public void open(OpenContext context) throws Exception {
    schemas = schemaSourceFactory.open();
    reader = table.contract();
  }

  @Override
  public void processElement(RowData raw, Context context, Collector<RowData> out)
      throws Exception {
    byte[] value = RawMessage.value(raw);
    if (value == null) {
      return;
    }
    Decoded decoded = ConfluentWire.decode(value, reader, schemas);
    if (decoded instanceof Decoded.Undecodable undecodable) {
      throw new IllegalStateException(
          "undecodable change of " + table.table() + ": " + undecodable.detail());
    }
    GenericRecord change = ((Decoded.Event) decoded).value();
    out.collect(
        row(
            RowKind.INSERT,
            ChangeRecords.bronzeValues(
                change,
                RawMessage.partition(raw),
                RawMessage.offset(raw),
                RawMessage.timestamp(raw))));
    context.output(
        silver,
        row(
            ChangeRecords.isDelete(change) ? RowKind.DELETE : RowKind.INSERT,
            ChangeRecords.silverValues(table, change)));
  }

  private static RowData row(RowKind kind, List<Object> values) {
    GenericRowData row = new GenericRowData(kind, values.size());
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

  @Override
  public TypeInformation<RowData> getProducedType() {
    return InternalTypeInfo.of(bronzeType);
  }
}
