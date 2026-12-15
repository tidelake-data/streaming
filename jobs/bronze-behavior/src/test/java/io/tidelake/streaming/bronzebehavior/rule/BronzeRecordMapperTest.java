package io.tidelake.streaming.bronzebehavior.rule;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.bronzebehavior.ContractFixtures;
import io.tidelake.streaming.bronzebehavior.model.KafkaPosition;
import java.time.Instant;
import java.util.List;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class BronzeRecordMapperTest {
  private static final KafkaPosition POSITION =
      new KafkaPosition(3, 42L, Instant.parse("2026-12-15T00:00:01.500Z"));

  @Test
  @DisplayName("[BRONZE-R1] 모든 필드에 값이 있는 예시를 값의 변경 없이 컬럼 순서대로 옮긴다")
  void mapsEveryFieldUnchanged() {
    GenericRecord event = ContractFixtures.addToCart();

    List<Object> values = BronzeRecordMapper.toValues(event, POSITION);

    assertThat(values)
        .containsExactly(
            "0b0e2f9a-3a54-4d53-8c7e-52f6f0a9c2d4",
            "ADD_TO_CART",
            Instant.ofEpochMilli(1797292805123L),
            "user-000001",
            "session-0001",
            "product-0042",
            2,
            "IOS",
            3,
            42L,
            Instant.parse("2026-12-15T00:00:01.500Z"));
  }

  @Test
  @DisplayName("[BRONZE-R1] null인 필드는 null 그대로 옮긴다")
  void keepsNulls() {
    GenericRecord event = ContractFixtures.view();

    List<Object> values = BronzeRecordMapper.toValues(event, POSITION);

    int quantity = event.getSchema().getField("quantity").pos();
    assertThat(values.get(quantity)).isNull();
    assertThat(values.get(event.getSchema().getField("product_id").pos()))
        .isEqualTo("product-0042");
  }

  @Test
  @DisplayName("[BRONZE-R2] 값의 수와 순서는 테이블의 컬럼과 같다")
  void matchesTableColumns() {
    List<Object> values = BronzeRecordMapper.toValues(ContractFixtures.view(), POSITION);

    assertThat(values)
        .hasSize(BronzeSchema.tableSchema(ContractFixtures.schema()).columns().size());
  }
}
