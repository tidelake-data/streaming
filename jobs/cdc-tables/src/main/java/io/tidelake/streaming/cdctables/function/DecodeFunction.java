package io.tidelake.streaming.cdctables.function;

import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.cdctables.rule.ChangeRecords;
import io.tidelake.streaming.cdctables.rule.ChangeRules;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.QuarantineRecords;
import io.tidelake.streaming.serialization.SchemaSource;
import io.tidelake.streaming.serialization.SchemaSourceFactory;
import io.tidelake.streaming.serialization.SourcePosition;
import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.metrics.Counter;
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
 * 메시지 값을 등록된 스키마로 읽고 규칙으로 판정해 세 가지를 낸다. 주 출력은 bronze의 행(격리하지 않은 레코드마다 하나, BRONZE-R10), 곁 출력은
 * silver의 행(삭제는 행의 종류를 삭제로 표시한다, CDC-R7)과 격리 레코드다.
 *
 * <p>읽지 못한 값은 {@code UNDECODABLE}로(CDCOPS-R1), 읽었지만 규칙을 어긴 값은 그 사유로(CDCOPS-R2) 격리하고 잡은 계속 돈다. 격리한
 * 레코드는 bronze에 남지 않으므로 격리 레코드가 원본의 키와 값의 바이트를 가진다. 레지스트리에 닿지 못한 것은 메시지의 잘못이 아니라서 예외로 올려 잡이 다시 시작하게
 * 한다. 값이 없는 메시지(삭제 뒤의 빈 표시)는 레코드가 아니라서 버린다.
 *
 * <p>상태가 없다. 판정은 {@link ChangeRules}가, 값의 변환은 {@link ChangeRecords}가 한다. 행의 컬럼 순서는 받은 행 타입(카탈로그에 있는
 * 테이블의 스키마)의 이름을 따른다.
 */
public final class DecodeFunction extends ProcessFunction<RowData, RowData>
    implements ResultTypeQueryable<RowData> {
  private static final long serialVersionUID = 1L;

  /** 격리 출력. 값은 격리 토픽에 그대로 실을 수 있게 전송 형식으로 직렬화된 격리 레코드다. */
  public static final OutputTag<byte[]> QUARANTINE =
      new OutputTag<>("quarantine", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);

  public static final String UNDECODABLE = "UNDECODABLE";

  /** 격리한 레코드를 보낼 토픽과 격리 레코드에 적을 잡 이름. */
  public record DlqRoute(String topic, String job) implements Serializable {}

  private final SchemaSourceFactory schemaSourceFactory;
  private final CdcTable table;
  private final RowType bronzeType;
  private final RowType silverType;
  private final OutputTag<RowData> silver;
  private final DlqRoute route;
  // 레지스트리 클라이언트와 해석한 스키마는 직렬화할 수 없다. 작업 노드에서 open() 때 만든다.
  private transient SchemaSource schemas;
  private transient Schema reader;
  private transient int quarantineSchemaId;
  private transient Counter quarantined;

  public DecodeFunction(
      SchemaSourceFactory schemaSourceFactory,
      CdcTable table,
      RowType bronzeType,
      RowType silverType,
      DlqRoute route) {
    this.schemaSourceFactory = schemaSourceFactory;
    this.table = table;
    this.bronzeType = bronzeType;
    this.silverType = silverType;
    this.silver = new OutputTag<>("silver", InternalTypeInfo.of(silverType));
    this.route = route;
  }

  /** silver의 행이 나가는 곁 출력. */
  public OutputTag<RowData> silver() {
    return silver;
  }

  @Override
  public void open(OpenContext context) throws Exception {
    schemas = schemaSourceFactory.open();
    reader = table.contract();
    // 격리 레코드의 스키마가 등록돼 있지 않으면 시작하지 않는다. 격리할 수 없는 채로 돌지 않게 한다.
    quarantineSchemaId =
        schemas.idOf(route.topic() + "-value", ContractSchemas.quarantinedRecord());
    quarantined = getRuntimeContext().getMetricGroup().counter("quarantined");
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
      quarantine(raw, context, UNDECODABLE, undecodable.detail());
      return;
    }
    GenericRecord change = ((Decoded.Event) decoded).value();
    Optional<ChangeRules.Violation> violation = ChangeRules.check(table, change);
    if (violation.isPresent()) {
      quarantine(raw, context, violation.get().reason(), violation.get().detail());
      return;
    }
    out.collect(
        row(
            RowKind.INSERT,
            ChangeRecords.bronzeValues(
                bronzeType.getFieldNames(),
                change,
                RawMessage.partition(raw),
                RawMessage.offset(raw),
                RawMessage.timestamp(raw))));
    context.output(
        silver,
        row(
            ChangeRecords.isDelete(change) ? RowKind.DELETE : RowKind.INSERT,
            ChangeRecords.silverValues(table, silverType.getFieldNames(), change)));
  }

  private void quarantine(RowData raw, Context context, String reason, String detail) {
    SourcePosition source =
        new SourcePosition(
            table.topic(),
            RawMessage.partition(raw),
            RawMessage.offset(raw),
            RawMessage.timestamp(raw));
    context.output(
        QUARANTINE,
        ConfluentWire.encode(
            quarantineSchemaId,
            QuarantineRecords.withOriginal(
                source, RawMessage.key(raw), RawMessage.value(raw), reason, detail, route.job())));
    quarantined.inc();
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
