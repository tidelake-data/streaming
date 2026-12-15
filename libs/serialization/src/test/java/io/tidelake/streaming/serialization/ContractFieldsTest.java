package io.tidelake.streaming.serialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

class ContractFieldsTest {
  private static final Schema CONTRACT = ContractSchemas.userBehaviorEvent();

  private static Schema field(String name) {
    return CONTRACT.getField(name).schema();
  }

  @Test
  void unionWithNullIsNullableAndItsValueTypeIsTheOtherBranch() {
    assertThat(ContractFields.isNullable(field("product_id"))).isTrue();
    assertThat(ContractFields.valueSchema(field("product_id")).getType())
        .isEqualTo(Schema.Type.STRING);
    assertThat(ContractFields.valueSchema(field("quantity")).getType()).isEqualTo(Schema.Type.INT);
  }

  @Test
  void plainFieldIsRequiredAndIsItsOwnValueType() {
    assertThat(ContractFields.isNullable(field("user_id"))).isFalse();
    assertThat(ContractFields.valueSchema(field("occurred_at"))).isEqualTo(field("occurred_at"));
  }

  @Test
  void unionWithoutNullIsNotNullable() {
    Schema union =
        Schema.createUnion(
            List.of(Schema.create(Schema.Type.STRING), Schema.create(Schema.Type.INT)));

    assertThat(ContractFields.isNullable(union)).isFalse();
    assertThat(ContractFields.valueSchema(union).getType()).isEqualTo(Schema.Type.STRING);
  }

  @Test
  void unionOfOnlyNullHasNoValueType() {
    Schema onlyNull = Schema.createUnion(List.of(Schema.create(Schema.Type.NULL)));

    assertThatThrownBy(() -> ContractFields.valueSchema(onlyNull))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
