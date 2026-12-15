package io.tidelake.streaming.connectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.serialization.ContractSchemas;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ContractColumnsTest {
  @Test
  @DisplayName("[BRONZE-R1] 계약의 필드가 순서와 이름 그대로 컬럼이 되고, 없을 수 있는 필드만 선택 컬럼이다")
  void mapsEveryContractFieldInOrder() {
    Schema contract = ContractSchemas.userBehaviorEvent();

    List<Types.NestedField> columns = ContractColumns.of(contract);

    assertThat(columns.stream().map(Types.NestedField::name))
        .containsExactlyElementsOf(contract.getFields().stream().map(Schema.Field::name).toList());
    assertThat(columns.stream().map(Types.NestedField::fieldId))
        .containsExactly(1, 2, 3, 4, 5, 6, 7, 8);
    assertThat(columns.stream().filter(Types.NestedField::isOptional).map(Types.NestedField::name))
        .containsExactly("product_id", "quantity");
    assertThat(columns.get(2).type()).isEqualTo(Types.TimestampType.withZone());
    assertThat(columns.get(6).type()).isEqualTo(Types.IntegerType.get());
    assertThat(columns.get(0).type()).isEqualTo(Types.StringType.get());
  }

  @Test
  void keepsPlainLongAndRejectsUnsupportedTypes() {
    Schema plain = SchemaBuilder.record("P").fields().requiredLong("n").endRecord();
    Schema unsupported = SchemaBuilder.record("U").fields().requiredDouble("d").endRecord();

    assertThat(ContractColumns.of(plain).get(0).type()).isEqualTo(Types.LongType.get());
    assertThatThrownBy(() -> ContractColumns.of(unsupported))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("d");
  }
}
