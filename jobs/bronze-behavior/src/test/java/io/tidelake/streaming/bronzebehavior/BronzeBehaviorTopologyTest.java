package io.tidelake.streaming.bronzebehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.bronzebehavior.function.RowDataConverter;
import io.tidelake.streaming.bronzebehavior.model.KafkaPosition;
import io.tidelake.streaming.bronzebehavior.rule.BronzeRecordMapper;
import io.tidelake.streaming.bronzebehavior.rule.BronzeSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** 가짜 source와 로컬 파일의 Iceberg 테이블로 토폴로지 전체를 미니 클러스터에서 돌린다. */
@Tag("integration")
class BronzeBehaviorTopologyTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(2)
              .build());

  private static final Instant KAFKA_TIME = Instant.parse("2026-12-15T00:00:01.500Z");

  @TempDir Path warehouse;

  private final Schema tableSchema = BronzeSchema.tableSchema(ContractFixtures.schema());

  private Table run(List<GenericRecord> events) throws Exception {
    Table table;
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
      BronzeBehaviorTable.ensure(
          catalog,
          BronzeBehaviorTable.IDENTIFIER,
          tableSchema,
          BronzeSchema.partitionSpec(tableSchema));
      table = catalog.loadTable(BronzeBehaviorTable.IDENTIFIER);
    }
    List<RowData> rows = new ArrayList<>();
    for (int i = 0; i < events.size(); i++) {
      KafkaPosition position = new KafkaPosition(i % 6, 100L + i, KAFKA_TIME);
      rows.add(RowDataConverter.toRowData(BronzeRecordMapper.toValues(events.get(i), position)));
    }

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    DataStream<RowData> source =
        env.fromData(rows, InternalTypeInfo.of(FlinkSchemaUtil.convert(tableSchema)));
    BronzeBehaviorTopology.build(source, TableLoader.fromHadoopTable(table.location()), 1);
    env.execute("bronze-behavior-test");

    table.refresh();
    return table;
  }

  private static List<Record> read(Table table) throws Exception {
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      List<Record> all = new ArrayList<>();
      records.forEach(all::add);
      return all;
    }
  }

  private static GenericRecord daysLater(GenericRecord event, int days) {
    GenericRecord copy = new GenericData.Record((GenericData.Record) event, true);
    copy.put("occurred_at", (Long) event.get("occurred_at") + Duration.ofDays(days).toMillis());
    copy.put("event_id", "00000000-0000-4000-8000-00000000000" + days);
    return copy;
  }

  @Test
  @DisplayName("[BRONZE-R1] [BRONZE-R2] 예시 이벤트가 값의 변경 없이 Kafka 위치와 함께 한 행씩 쌓인다")
  void appendsEveryEventUnchangedWithKafkaPosition() throws Exception {
    Table table = run(ContractFixtures.all());

    Map<Object, Record> byId =
        read(table).stream().collect(Collectors.toMap(row -> row.getField("event_id"), row -> row));
    assertThat(byId).hasSize(2);
    Record cart = byId.get("0b0e2f9a-3a54-4d53-8c7e-52f6f0a9c2d4");
    assertThat(cart.getField("event_type")).isEqualTo("ADD_TO_CART");
    assertThat(cart.getField("user_id")).isEqualTo("user-000001");
    assertThat(cart.getField("product_id")).isEqualTo("product-0042");
    assertThat(cart.getField("quantity")).isEqualTo(2);
    assertThat(cart.getField("platform")).isEqualTo("IOS");
    assertThat(((OffsetDateTime) cart.getField("occurred_at")).toInstant())
        .isEqualTo(Instant.ofEpochMilli(1797292805123L));
    assertThat(cart.getField("kafka_partition")).isEqualTo(0);
    assertThat(cart.getField("kafka_offset")).isEqualTo(100L);
    assertThat(((OffsetDateTime) cart.getField("kafka_timestamp")).toInstant())
        .isEqualTo(KAFKA_TIME);
    Record view = byId.get("7f6c1c0e-6b1f-4b0a-9a53-1c2f0d6c1a11");
    assertThat(view.getField("quantity")).isNull();
    assertThat(view.getField("kafka_offset")).isEqualTo(101L);
  }

  @Test
  @DisplayName("[BRONZE-R3] 날짜가 다른 이벤트는 서로 다른 파티션에 들어간다")
  void writesDifferentDaysToDifferentPartitions() throws Exception {
    GenericRecord first = ContractFixtures.view();

    Table table = run(List.of(first, daysLater(first, 2), daysLater(first, 2 + 1)));

    List<String> partitions = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> partitions.add(task.file().partition().toString()));
    }
    assertThat(partitions.stream().distinct()).hasSize(3);
    assertThat(read(table)).hasSize(3);
  }

  @Test
  @DisplayName("[BRONZE-R4] 넣은 이벤트 수와 쌓인 행 수가 같고 event_id 집합이 같다")
  void keepsEveryEventExactlyOnce() throws Exception {
    List<GenericRecord> events = new ArrayList<>();
    for (int i = 0; i < 500; i++) {
      GenericRecord event =
          new GenericData.Record((GenericData.Record) ContractFixtures.view(), true);
      event.put("event_id", String.format("00000000-0000-4000-8000-%012d", i));
      events.add(event);
    }

    Table table = run(events);

    List<Object> ids = read(table).stream().map(row -> row.getField("event_id")).toList();
    assertThat(ids).hasSize(500).doesNotHaveDuplicates();
    assertThat(ids)
        .containsExactlyInAnyOrderElementsOf(
            events.stream().map(event -> event.get("event_id")).toList());
  }
}
