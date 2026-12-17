package io.tidelake.streaming.silverbehavior.rule;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.serialization.ContractFixtures;
import java.util.List;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SilverSchemaTest {
  private final Schema table = SilverSchema.tableSchema(ContractFixtures.schema());

  @Test
  @DisplayName("[SILVER-R9] 테이블은 계약의 필드 전부와 Kafka의 파티션, 오프셋, 도착 시각을 가진다")
  void tableHasEveryContractFieldThenKafkaColumns() {
    List<String> contractFields =
        ContractFixtures.schema().getFields().stream().map(field -> field.name()).toList();

    List<String> columns = table.columns().stream().map(Types.NestedField::name).toList();

    assertThat(columns)
        .startsWith(contractFields.toArray(String[]::new))
        .endsWith("kafka_partition", "kafka_offset", "kafka_timestamp")
        .hasSize(contractFields.size() + 3);
  }

  @Test
  @DisplayName("[SILVER-R9] 도착 시각은 bronze와 같이 시간대 있는 시각이고 비어 있을 수 없다")
  void arrivalTimeIsARequiredTimestamp() {
    assertThat(table.findType("kafka_timestamp")).isEqualTo(Types.TimestampType.withZone());
    assertThat(table.findField("kafka_timestamp").isRequired()).isTrue();
  }
}
