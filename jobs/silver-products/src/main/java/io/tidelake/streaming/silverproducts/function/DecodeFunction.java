package io.tidelake.streaming.silverproducts.function;

import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.SchemaSource;
import io.tidelake.streaming.serialization.SchemaSourceFactory;
import io.tidelake.streaming.silverproducts.rule.ProductChanges;
import java.time.Instant;
import java.util.List;
import org.apache.avro.Schema;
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

/**
 * 메시지 값을 등록된 스키마로 읽어 silver.products의 행으로 만든다. 삭제는 행의 종류를 삭제로 표시한다.
 *
 * <p>읽지 못한 값은 잡을 실패시킨다. 이 토픽에 쓰는 것은 계약의 스키마로만 쓰는 커넥터 하나라서, 읽지 못하는 값은 건너뛸 일이 아니라 고칠 일이다(격리는 6단계).
 */
public final class DecodeFunction extends ProcessFunction<byte[], RowData>
    implements ResultTypeQueryable<RowData> {
  private static final long serialVersionUID = 1L;

  private final SchemaSourceFactory schemaSourceFactory;
  private final String readerSchemaJson;
  private final RowType rowType;
  // 레지스트리 클라이언트와 해석한 스키마는 직렬화할 수 없다. 작업 노드에서 open() 때 만든다.
  private transient SchemaSource schemas;
  private transient Schema reader;

  public DecodeFunction(SchemaSourceFactory schemaSourceFactory, Schema reader, RowType rowType) {
    this.schemaSourceFactory = schemaSourceFactory;
    this.readerSchemaJson = reader.toString();
    this.rowType = rowType;
  }

  @Override
  public void open(OpenContext context) throws Exception {
    schemas = schemaSourceFactory.open();
    reader = new Schema.Parser().parse(readerSchemaJson);
  }

  @Override
  public void processElement(byte[] value, Context context, Collector<RowData> out)
      throws Exception {
    Decoded decoded = ConfluentWire.decode(value, reader, schemas);
    if (decoded instanceof Decoded.Undecodable undecodable) {
      throw new IllegalStateException("undecodable product change: " + undecodable.detail());
    }
    var change = ((Decoded.Event) decoded).value();
    List<Object> values = ProductChanges.tableValues(change);
    GenericRowData row =
        new GenericRowData(
            ProductChanges.isDelete(change) ? RowKind.DELETE : RowKind.INSERT, values.size());
    for (int i = 0; i < values.size(); i++) {
      row.setField(i, internal(values.get(i)));
    }
    out.collect(row);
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
    return InternalTypeInfo.of(rowType);
  }
}
