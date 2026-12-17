package io.tidelake.streaming.connectors;

import com.clickhouse.data.ClickHouseColumn;
import io.tidelake.streaming.serialization.ContractFields;
import io.tidelake.streaming.serialization.ContractTables;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.flink.connector.clickhouse.convertor.ColumnBinding;
import org.apache.flink.connector.clickhouse.convertor.DataMapper;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;

/** 계약의 테이블 한 행을 ClickHouse 커넥터가 받는 모양(컬럼 이름과 값, 컬럼의 타입)으로 옮긴다(GOLD-R13). */
public final class ClickHouseRowMapper extends DataMapper<RowData> {
  private static final long serialVersionUID = 1L;

  /** 행에서 값을 읽는 방법. */
  private enum Kind {
    TEXT,
    INT,
    LONG,
    TIME
  }

  private final String[] names;
  // ClickHouse 컬럼 타입. 테이블을 만드는 문장과 같은 값이다.
  private final String[] types;
  private final Kind[] kinds;
  private final int[] precisions;

  private ClickHouseRowMapper(String[] names, String[] types, Kind[] kinds, int[] precisions) {
    this.names = names;
    this.types = types;
    this.kinds = kinds;
    this.precisions = precisions;
  }

  /**
   * 계약의 테이블과 그 행의 형식으로 만든다.
   *
   * @param rowType Flink가 흘려보내는 행의 형식. 컬럼의 이름과 순서가 계약의 필드와 같아야 한다
   */
  public static ClickHouseRowMapper of(ContractTables.Table table, RowType rowType) {
    List<Schema.Field> fields = table.schema().getFields();
    List<String> contractNames = fields.stream().map(Schema.Field::name).toList();
    if (!contractNames.equals(rowType.getFieldNames())) {
      throw new IllegalArgumentException(
          "row columns "
              + rowType.getFieldNames()
              + " differ from the fields of "
              + table.name()
              + " "
              + contractNames);
    }
    int size = fields.size();
    String[] names = new String[size];
    String[] types = new String[size];
    Kind[] kinds = new Kind[size];
    int[] precisions = new int[size];
    for (int i = 0; i < size; i++) {
      Schema.Field field = fields.get(i);
      names[i] = field.name();
      types[i] = ClickHouseTables.columnType(field);
      kinds[i] = kind(ContractFields.valueSchema(field.schema()));
      precisions[i] =
          kinds[i] == Kind.TIME ? LogicalTypeChecks.getPrecision(rowType.getTypeAt(i)) : 0;
    }
    return new ClickHouseRowMapper(names, types, kinds, precisions);
  }

  // 옮길 줄 모르는 타입은 ClickHouseTables.columnType이 먼저 거른다.
  private static Kind kind(Schema value) {
    return switch (value.getType()) {
      case INT -> Kind.INT;
      case LONG -> value.getLogicalType() == null ? Kind.LONG : Kind.TIME;
      default -> Kind.TEXT;
    };
  }

  @Override
  public void toMap(RowData row, Map<String, Object> out) {
    for (int i = 0; i < names.length; i++) {
      out.put(names[i], row.isNullAt(i) ? null : value(row, i));
    }
  }

  private Object value(RowData row, int index) {
    return switch (kinds[index]) {
      case TEXT -> row.getString(index).toString();
      case INT -> row.getInt(index);
      case LONG -> row.getLong(index);
      case TIME ->
          Instant.ofEpochMilli(row.getTimestamp(index, precisions[index]).getMillisecond())
              .atZone(ZoneOffset.UTC);
    };
  }

  @Override
  public List<ColumnBinding> bindings() {
    List<ColumnBinding> bindings = new ArrayList<>();
    for (int i = 0; i < names.length; i++) {
      bindings.add(ColumnBinding.of(names[i], names[i], ClickHouseColumn.of(names[i], types[i])));
    }
    return bindings;
  }
}
