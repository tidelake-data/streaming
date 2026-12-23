package io.tidelake.streaming.silverproducts.rule;

import io.tidelake.streaming.serialization.ContractFields;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.avro.Schema;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** silver.products의 컬럼. 계약의 변경 레코드에서 만든다. 컬럼을 손으로 나열하지 않는다. */
public final class ProductSchema {
  /** 변경의 종류. 테이블에는 두지 않고 행을 지울지 고쳐 쓸지를 정하는 데만 쓴다. */
  public static final String OP = "op";

  /** 원천의 커밋 시각. 테이블에는 두지 않는다(원천 테이블의 값이 아니다). */
  public static final String SOURCE_TS_MS = "source_ts_ms";

  /** 같은 키에서 어느 변경이 나중인지 가리는 위치 값. 테이블에 남겨 행이 어느 변경까지 반영했는지 보인다. */
  public static final String SOURCE_LSN = "source_lsn";

  public static final String PRODUCT_ID = "product_id";
  public static final String UPDATED_AT = "updated_at";

  private ProductSchema() {}

  /** 테이블에 두는 계약의 필드. 원천의 컬럼과 위치 값이다. */
  public static List<Schema.Field> tableFields(Schema contract) {
    return contract.getFields().stream()
        .filter(field -> !field.name().equals(OP) && !field.name().equals(SOURCE_TS_MS))
        .toList();
  }

  /** 기본 키 product_id가 테이블의 식별자다. 키마다 한 행을 두고 고쳐 쓴다(CDC-R7). */
  public static org.apache.iceberg.Schema tableSchema(Schema contract) {
    List<Types.NestedField> columns = new ArrayList<>();
    int identifier = 0;
    for (Schema.Field field : tableFields(contract)) {
      int id = columns.size() + 1;
      Type type = columnType(field);
      columns.add(
          ContractFields.isNullable(field.schema())
              ? Types.NestedField.optional(id, field.name(), type)
              : Types.NestedField.required(id, field.name(), type));
      if (field.name().equals(PRODUCT_ID)) {
        identifier = id;
      }
    }
    return new org.apache.iceberg.Schema(columns, Set.of(identifier));
  }

  /** 상품 수는 이벤트 수보다 훨씬 작고 키로만 찾는다. 파티션을 나누지 않는다. */
  public static PartitionSpec partitionSpec() {
    return PartitionSpec.unpartitioned();
  }

  private static Type columnType(Schema.Field field) {
    // 계약에서는 커넥터가 내보내는 문자열이다. 테이블에서는 시각으로 둔다.
    if (field.name().equals(UPDATED_AT)) {
      return Types.TimestampType.withZone();
    }
    Schema value = ContractFields.valueSchema(field.schema());
    return switch (value.getType()) {
      case STRING -> Types.StringType.get();
      case LONG -> Types.LongType.get();
      default ->
          throw new IllegalArgumentException(
              "unsupported contract type for field " + field.name() + ": " + value.getType());
    };
  }
}
