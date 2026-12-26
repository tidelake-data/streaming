package io.tidelake.streaming.cdctables.rule;

import io.tidelake.streaming.connectors.ContractColumns;
import io.tidelake.streaming.serialization.ContractFields;
import io.tidelake.streaming.serialization.ContractSources;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.avro.Schema;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * 원천 테이블 하나를 bronze와 silver로 옮기는 데 필요한 정의. 계약(sources.toml과 변경 레코드의 스키마)에서 만들고 컬럼을 손으로 나열하지 않는다.
 *
 * <p>연산자에 실려 작업 노드로 가므로 직렬화할 수 있는 값만 가진다. 스키마는 JSON 글자로 둔다.
 *
 * @param table 원천 테이블의 이름. bronze.cdc_&lt;table&gt;과 silver.&lt;table&gt;의 이름이 된다
 * @param topic 이 테이블의 변경이 들어오는 토픽
 * @param contractJson 변경 레코드의 Avro 스키마
 * @param primaryKey 기본 키 컬럼들. silver의 식별자이고 순서 판정의 키다
 * @param timestampColumns 원천 타입이 timestamptz인 컬럼들. 계약에서는 문자열이고 silver에서는 시각이다
 */
public record CdcTable(
    String table,
    String topic,
    String contractJson,
    List<String> primaryKey,
    List<String> timestampColumns)
    implements Serializable {
  /** 변경의 종류. silver에는 두지 않고 행을 지울지 고쳐 쓸지를 정하는 데만 쓴다. */
  public static final String OP = "op";

  /** 원천의 커밋 시각(밀리초). silver에는 두지 않는다(원천 테이블의 값이 아니다). */
  public static final String SOURCE_TS_MS = "source_ts_ms";

  /** 같은 키에서 어느 변경이 나중인지 가리는 위치 값. silver에 남겨 행이 어느 변경까지 반영했는지 보인다. */
  public static final String SOURCE_LSN = "source_lsn";

  /** bronze에만 있는 컬럼. source_ts_ms를 시각 타입으로 옮긴 것이다. 정수 컬럼으로는 날짜로 나눌 수 없다(BRONZE-R11). */
  public static final String SOURCE_COMMITTED_AT = "source_committed_at";

  private static final String TEXT = "text";
  private static final String BIGINT = "bigint";
  private static final String TIMESTAMPTZ = "timestamptz";
  private static final Set<String> SUPPORTED_TYPES = Set.of(TEXT, BIGINT, TIMESTAMPTZ);

  public CdcTable {
    primaryKey = List.copyOf(primaryKey);
    timestampColumns = List.copyOf(timestampColumns);
  }

  /** 계약의 원천 하나에서 만든다. 옮길 줄 모르는 타입의 컬럼이 있으면 잡을 띄우지 않고 실패한다. */
  public static CdcTable of(ContractSources.Source source) {
    List<String> timestamps = new ArrayList<>();
    for (ContractSources.Column column : source.columns()) {
      if (!SUPPORTED_TYPES.contains(column.type())) {
        throw new IllegalArgumentException(
            "unsupported source column type for "
                + source.name()
                + "."
                + column.name()
                + ": "
                + column.type());
      }
      if (column.type().equals(TIMESTAMPTZ)) {
        timestamps.add(column.name());
      }
    }
    return new CdcTable(
        source.table(),
        source.topic(),
        source.schema().toString(),
        source.primaryKey(),
        timestamps);
  }

  public Schema contract() {
    return new Schema.Parser().parse(contractJson);
  }

  public TableIdentifier bronzeIdentifier() {
    return TableIdentifier.of("bronze", "cdc_" + table);
  }

  public TableIdentifier silverIdentifier() {
    return TableIdentifier.of("silver", table);
  }

  /** 계약의 필드를 값 그대로 순서대로 옮기고, 커밋 시각과 원본을 되짚을 Kafka 위치 컬럼을 끝에 붙인다(BRONZE-R10). */
  public org.apache.iceberg.Schema bronzeSchema() {
    List<Types.NestedField> columns = new ArrayList<>(ContractColumns.of(contract()));
    int next = columns.size() + 1;
    columns.add(
        Types.NestedField.optional(next, SOURCE_COMMITTED_AT, Types.TimestampType.withZone()));
    columns.add(
        Types.NestedField.required(
            next + 1, ContractColumns.KAFKA_PARTITION, Types.IntegerType.get()));
    columns.add(
        Types.NestedField.required(next + 2, ContractColumns.KAFKA_OFFSET, Types.LongType.get()));
    columns.add(
        Types.NestedField.required(
            next + 3, ContractColumns.KAFKA_TIMESTAMP, Types.TimestampType.withZone()));
    return new org.apache.iceberg.Schema(columns);
  }

  /** 원천의 커밋 시각의 날짜(UTC)로 나눈다(BRONZE-R11). 재처리와 보존이 날짜 단위로 이뤄지기 때문이다. */
  public static PartitionSpec bronzePartitionSpec(org.apache.iceberg.Schema bronze) {
    return PartitionSpec.builderFor(bronze).day(SOURCE_COMMITTED_AT).build();
  }

  /** silver에 두는 계약의 필드. 원천의 컬럼과 위치 값이다. */
  public static List<Schema.Field> silverFields(Schema contract) {
    return contract.getFields().stream()
        .filter(field -> !field.name().equals(OP) && !field.name().equals(SOURCE_TS_MS))
        .toList();
  }

  /** 기본 키가 테이블의 식별자다. 키마다 한 행을 두고 고쳐 쓴다(CDC-R7). */
  public org.apache.iceberg.Schema silverSchema() {
    List<Types.NestedField> columns = new ArrayList<>();
    Set<Integer> identifiers = new HashSet<>();
    for (Schema.Field field : silverFields(contract())) {
      int id = columns.size() + 1;
      Type type = silverType(field);
      columns.add(
          ContractFields.isNullable(field.schema())
              ? Types.NestedField.optional(id, field.name(), type)
              : Types.NestedField.required(id, field.name(), type));
      if (primaryKey.contains(field.name())) {
        identifiers.add(id);
      }
    }
    if (identifiers.size() != primaryKey.size()) {
      throw new IllegalArgumentException(
          "primary key of " + table + " is not in the change record: " + primaryKey);
    }
    return new org.apache.iceberg.Schema(columns, identifiers);
  }

  /** 원천 테이블의 행 수는 이벤트 수보다 훨씬 작고 키로만 찾는다. 파티션을 나누지 않는다. */
  public static PartitionSpec silverPartitionSpec() {
    return PartitionSpec.unpartitioned();
  }

  private Type silverType(Schema.Field field) {
    // 계약에서는 커넥터가 내보내는 문자열이다. 테이블에서는 시각으로 둔다.
    if (timestampColumns.contains(field.name())) {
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
