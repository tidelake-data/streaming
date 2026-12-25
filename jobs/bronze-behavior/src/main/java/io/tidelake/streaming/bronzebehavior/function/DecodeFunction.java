package io.tidelake.streaming.bronzebehavior.function;

import io.tidelake.streaming.bronzebehavior.model.KafkaPosition;
import io.tidelake.streaming.bronzebehavior.rule.BronzeRecordMapper;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.QuarantineRecords;
import io.tidelake.streaming.serialization.SchemaSource;
import io.tidelake.streaming.serialization.SchemaSourceFactory;
import io.tidelake.streaming.serialization.SourcePosition;
import java.io.Serializable;
import org.apache.avro.Schema;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * 메시지 값을 등록된 스키마로 읽어 bronze의 행으로 만든다. 읽지 못한 메시지는 잡을 멈추지 않고 격리 출력으로 보낸다(BRONZE-R6).
 *
 * <p>상태가 없다. 읽을 수 있는지의 판정은 {@link ConfluentWire}가, 값의 변환은 {@link BronzeRecordMapper}가 한다.
 */
public final class DecodeFunction extends ProcessFunction<RowData, RowData>
    implements ResultTypeQueryable<RowData> {
  private static final long serialVersionUID = 1L;

  /** 격리 출력. 값은 격리 토픽에 그대로 실을 수 있게 전송 형식으로 직렬화된 격리 레코드다. */
  public static final OutputTag<byte[]> QUARANTINE =
      new OutputTag<>("quarantine", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);

  public static final String REASON = "UNDECODABLE";

  /** 어느 토픽의 메시지를 어느 잡이 읽어 어느 격리 토픽으로 보내는지. */
  public record Route(String sourceTopic, String dlqTopic, String job) implements Serializable {}

  private final SchemaSourceFactory schemaSourceFactory;
  private final String readerSchemaJson;
  private final RowType rowType;
  private final Route route;
  // 레지스트리 클라이언트와 해석한 스키마는 직렬화할 수 없다. 작업 노드에서 open() 때 만든다.
  private transient SchemaSource schemas;
  private transient Schema reader;
  private transient int quarantineSchemaId;
  private transient Counter quarantined;

  public DecodeFunction(
      SchemaSourceFactory schemaSourceFactory, Schema reader, RowType rowType, Route route) {
    this.schemaSourceFactory = schemaSourceFactory;
    this.readerSchemaJson = reader.toString();
    this.rowType = rowType;
    this.route = route;
  }

  @Override
  public void open(OpenContext context) throws Exception {
    schemas = schemaSourceFactory.open();
    reader = new Schema.Parser().parse(readerSchemaJson);
    // 격리 레코드의 스키마가 등록돼 있지 않으면 시작하지 않는다. 격리할 수 없는 채로 돌지 않게 한다.
    quarantineSchemaId =
        schemas.idOf(route.dlqTopic() + "-value", ContractSchemas.quarantinedRecord());
    quarantined = getRuntimeContext().getMetricGroup().counter("quarantined");
  }

  @Override
  public void processElement(RowData raw, Context context, Collector<RowData> out)
      throws Exception {
    byte[] value = RawMessage.value(raw);
    Decoded decoded = ConfluentWire.decode(value, reader, schemas);
    if (decoded instanceof Decoded.Event event) {
      KafkaPosition position =
          new KafkaPosition(
              RawMessage.partition(raw), RawMessage.offset(raw), RawMessage.timestamp(raw));
      out.collect(RowDataConverter.toRowData(BronzeRecordMapper.toValues(event.value(), position)));
    } else if (decoded instanceof Decoded.Undecodable undecodable) {
      SourcePosition source =
          new SourcePosition(
              route.sourceTopic(),
              RawMessage.partition(raw),
              RawMessage.offset(raw),
              RawMessage.timestamp(raw));
      context.output(
          QUARANTINE,
          ConfluentWire.encode(
              quarantineSchemaId,
              QuarantineRecords.withOriginal(
                  source, RawMessage.key(raw), value, REASON, undecodable.detail(), route.job())));
      quarantined.inc();
    }
  }

  @Override
  public TypeInformation<RowData> getProducedType() {
    return InternalTypeInfo.of(rowType);
  }
}
