package io.tidelake.streaming.connectors;

import io.tidelake.streaming.serialization.ContractFields;
import io.tidelake.streaming.serialization.ContractTables;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;

/** 계약의 테이블 정의에서 ClickHouse 테이블을 만드는 문장을 만든다. 컬럼을 손으로 나열하지 않는다(GOLD-R13). */
public final class ClickHouseTables {
  // 이름을 문장에 그대로 잇는다. 식별자로 쓸 수 있는 글자만 받는다.
  private static final Pattern IDENTIFIER = Pattern.compile("[a-z_][a-z0-9_]*");

  private ClickHouseTables() {}

  /**
   * 테이블이 없을 때만 만드는 문장.
   *
   * <p>엔진은 ReplacingMergeTree이고 정렬 키는 계약의 키다. 같은 키의 행 가운데 versionColumn이 가장 큰 행이 남는다(메인 레포
   * ADR-0009).
   */
  public static String createTable(ContractTables.Table table, String versionColumn) {
    Schema contract = table.schema();
    List<String> columns = new ArrayList<>();
    for (Schema.Field field : contract.getFields()) {
      columns.add(quoted(field.name()) + " " + columnType(field));
    }
    List<String> order = new ArrayList<>();
    for (String key : table.key()) {
      Schema.Field field = field(contract, key);
      if (ContractFields.isNullable(field.schema())) {
        throw new IllegalArgumentException("key column must not be nullable: " + key);
      }
      order.add(quoted(key));
    }
    field(contract, versionColumn);
    return "CREATE TABLE IF NOT EXISTS "
        + quoted(table.namespace())
        + "."
        + quoted(table.shortName())
        + " ("
        + String.join(", ", columns)
        + ") ENGINE = ReplacingMergeTree("
        + quoted(versionColumn)
        + ") ORDER BY ("
        + String.join(", ", order)
        + ")";
  }

  private static Schema.Field field(Schema contract, String name) {
    Schema.Field field = contract.getField(name);
    if (field == null) {
      throw new IllegalArgumentException(
          "column not in schema " + contract.getName() + ": " + name);
    }
    return field;
  }

  private static String quoted(String name) {
    if (!IDENTIFIER.matcher(name).matches()) {
      throw new IllegalArgumentException("not an identifier: " + name);
    }
    return "`" + name + "`";
  }

  /** 계약의 필드 하나에 맞는 ClickHouse 컬럼 타입. 테이블을 만드는 문장과 쓰는 쪽이 같은 타입을 쓴다. */
  static String columnType(Schema.Field field) {
    Schema value = ContractFields.valueSchema(field.schema());
    String type =
        switch (value.getType()) {
          case STRING, ENUM -> "String";
          case INT -> "Int32";
          case LONG ->
              value.getLogicalType() instanceof LogicalTypes.TimestampMillis
                  ? "DateTime64(3, 'UTC')"
                  : "Int64";
          default ->
              throw new IllegalArgumentException(
                  "unsupported contract type for field " + field.name() + ": " + value.getType());
        };
    return ContractFields.isNullable(field.schema()) ? "Nullable(" + type + ")" : type;
  }
}
