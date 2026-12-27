package io.tidelake.streaming.cdctables;

import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.serialization.ContractSources;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * 잡이 가진 계약보다 새 버전의 원천 정의. 원천 테이블에 null 허용 컬럼 하나를 더하고 계약에 올린 상황을 만든다(CDCOPS-R7).
 *
 * <p>계약에 올리는 절차(메인 레포 design 015)대로 sources.toml에는 {@code nullable = true} 컬럼을, 스키마에는 기본값 null인 필드를
 * 테이블 컬럼의 끝(커넥터가 붙이는 {@code op} 앞)에 더한다.
 */
final class NewerSources {
  static final String ADDED_COLUMN = "note";
  private static final String PRODUCTS = "commerce.public.products";

  private NewerSources() {}

  /** 컬럼이 하나 더해진 상품 원천. */
  static ContractSources.Source products() {
    ContractSources.Source current = ContractSources.source(PRODUCTS);
    List<ContractSources.Column> columns = new ArrayList<>(current.columns());
    columns.add(new ContractSources.Column(ADDED_COLUMN, "text", true));
    return new ContractSources.Source(
        current.name(),
        current.topic(),
        current.primaryKey(),
        columns,
        withField(current.schema(), CdcTable.OP));
  }

  static CdcTable productsTable() {
    return CdcTable.of(products());
  }

  /** 새 계약으로 쓴 상품 변경. 테스트는 달라지는 값만 넘긴다. */
  static GenericRecord product(String productId, String op, Long lsn, long price, String note) {
    GenericRecord current = Changes.product(productId, op, lsn, price);
    GenericRecord record = new GenericData.Record(products().schema());
    for (Schema.Field field : current.getSchema().getFields()) {
      record.put(field.name(), current.get(field.name()));
    }
    record.put(ADDED_COLUMN, note);
    return record;
  }

  private static Schema withField(Schema schema, String before) {
    List<Schema.Field> fields = new ArrayList<>();
    for (Schema.Field field : schema.getFields()) {
      if (field.name().equals(before)) {
        fields.add(
            new Schema.Field(
                ADDED_COLUMN,
                Schema.createUnion(
                    Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)),
                "계약에 새로 올린 null 허용 컬럼",
                Schema.Field.NULL_DEFAULT_VALUE));
      }
      fields.add(new Schema.Field(field, field.schema()));
    }
    return Schema.createRecord(
        schema.getName(), schema.getDoc(), schema.getNamespace(), false, fields);
  }
}
