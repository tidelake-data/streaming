package io.tidelake.streaming.bronzebehavior.rule;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.bronzebehavior.ContractFixtures;
import java.util.List;
import org.apache.avro.SchemaBuilder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class BronzeSchemaTest {
  private final Schema table = BronzeSchema.tableSchema(ContractFixtures.schema());

  @Test
  @DisplayName("[BRONZE-R2] 테이블은 계약의 필드 전부와 Kafka의 파티션, 오프셋, 기록 시각을 가진다")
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
  @DisplayName("[BRONZE-R2] 필수 필드는 필수로, null일 수 있는 필드는 선택으로 옮긴다")
  void keepsNullability() {
    assertThat(table.findField("event_id").isRequired()).isTrue();
    assertThat(table.findField("occurred_at").isRequired()).isTrue();
    assertThat(table.findField("product_id").isOptional()).isTrue();
    assertThat(table.findField("quantity").isOptional()).isTrue();
  }

  @Test
  @DisplayName("[BRONZE-R2] 문자열과 enum은 문자열로, 밀리초 시각은 시간대 있는 시각으로 옮긴다")
  void mapsTypes() {
    assertThat(table.findType("event_id")).isEqualTo(Types.StringType.get());
    assertThat(table.findType("event_type")).isEqualTo(Types.StringType.get());
    assertThat(table.findType("quantity")).isEqualTo(Types.IntegerType.get());
    assertThat(table.findType("occurred_at")).isEqualTo(Types.TimestampType.withZone());
    assertThat(table.findType("kafka_partition")).isEqualTo(Types.IntegerType.get());
    assertThat(table.findType("kafka_offset")).isEqualTo(Types.LongType.get());
    assertThat(table.findType("kafka_timestamp")).isEqualTo(Types.TimestampType.withZone());
  }

  @Test
  @DisplayName("[BRONZE-R3] 테이블은 occurred_at의 날짜로 파티션한다")
  void partitionsByDayOfOccurredAt() {
    PartitionSpec spec = BronzeSchema.partitionSpec(table);

    assertThat(spec.fields()).hasSize(1);
    assertThat(spec.fields().get(0).transform().toString()).isEqualTo("day");
    assertThat(spec.fields().get(0).sourceId()).isEqualTo(table.findField("occurred_at").fieldId());
  }

  @Test
  @DisplayName("[BRONZE-R2] 옮길 줄 모르는 타입이 계약에 생기면 조용히 넘기지 않고 실패한다")
  void rejectsUnsupportedTypes() {
    org.apache.avro.Schema withBytes =
        SchemaBuilder.record("WithBytes").fields().requiredBytes("payload").endRecord();

    assertThatThrownBy(() -> BronzeSchema.tableSchema(withBytes))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("payload");
  }
}
