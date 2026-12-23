package io.tidelake.streaming.bronzebehavior;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.bronzebehavior.function.DecodeFunction;
import io.tidelake.streaming.bronzebehavior.function.RawMessage;
import io.tidelake.streaming.bronzebehavior.rule.BronzeSchema;
import io.tidelake.streaming.connectors.CollectingDlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractFixtures;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.InMemorySchemas;
import io.tidelake.streaming.serialization.NewerContract;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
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

  private static final String TOPIC = "commerce.behavior.v1";
  private static final String DLQ_TOPIC = "commerce.behavior.dlq.v1";

  private static byte[] wire(GenericRecord event) {
    return ConfluentWire.encode(InMemorySchemas.BEHAVIOR_ID, event);
  }

  private Table run(List<GenericRecord> events) throws Exception {
    return runRaw(events.stream().map(BronzeBehaviorTopologyTest::wire).toList());
  }

  /** 메시지 값의 바이트를 Kafka에서 온 것처럼 넣고 토폴로지 전체를 돌린다. */
  private Table runRaw(List<byte[]> values) throws Exception {
    CollectingDlqSink.clear();
    Table table;
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
      IcebergTables.ensure(
          catalog,
          BronzeBehaviorTopology.TABLE,
          tableSchema,
          BronzeSchema.partitionSpec(tableSchema));
      table = catalog.loadTable(BronzeBehaviorTopology.TABLE);
    }
    List<RowData> messages = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      byte[] key = ("user-" + i).getBytes(StandardCharsets.UTF_8);
      messages.add(RawMessage.toRow(key, values.get(i), i % 6, 100L + i, KAFKA_TIME));
    }

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    DataStream<RowData> source = env.fromData(messages, InternalTypeInfo.of(RawMessage.ROW_TYPE));
    DecodeFunction decode =
        new DecodeFunction(
            InMemorySchemas.factory(),
            ContractFixtures.schema(),
            FlinkSchemaUtil.convert(tableSchema),
            new DecodeFunction.Route(TOPIC, DLQ_TOPIC, BronzeBehaviorTopology.JOB));
    BronzeBehaviorTopology.build(
        source, decode, TableLoader.fromHadoopTable(table.location()), new CollectingDlqSink(), 1);
    env.execute("bronze-behavior-test");

    table.refresh();
    return table;
  }

  private static List<GenericRecord> quarantined() throws Exception {
    List<GenericRecord> records = new ArrayList<>();
    for (byte[] value : CollectingDlqSink.received()) {
      Decoded decoded =
          ConfluentWire.decode(value, ContractSchemas.quarantinedRecord(), new InMemorySchemas());
      records.add(((Decoded.Event) decoded).value());
    }
    return records;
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
  @DisplayName("[BRONZE-R8] 잡보다 새 계약으로 쓴 메시지도 격리되지 않고, 아는 필드는 그대로, 새 event_type은 UNKNOWN으로 쌓인다")
  void appendsMessagesWrittenWithANewerContract() throws Exception {
    byte[] withNewField =
        ConfluentWire.encode(
            InMemorySchemas.NEWER_BEHAVIOR_ID,
            NewerContract.of(ContractFixtures.view(), "VIEW", "search"));
    byte[] withNewEventType =
        ConfluentWire.encode(
            InMemorySchemas.NEWER_BEHAVIOR_ID,
            NewerContract.of(ContractFixtures.addToCart(), NewerContract.ADDED_EVENT_TYPE, null));

    Table table = runRaw(List.of(withNewField, withNewEventType));

    Map<Object, Record> byId =
        read(table).stream().collect(Collectors.toMap(row -> row.getField("event_id"), row -> row));
    assertThat(byId).hasSize(2);
    Record view = byId.get("7f6c1c0e-6b1f-4b0a-9a53-1c2f0d6c1a11");
    assertThat(view.getField("event_type")).isEqualTo("VIEW");
    assertThat(view.getField("quantity")).isNull();
    Record cart = byId.get("0b0e2f9a-3a54-4d53-8c7e-52f6f0a9c2d4");
    assertThat(cart.getField("event_type")).isEqualTo("UNKNOWN");
    assertThat(cart.getField("product_id")).isEqualTo("product-0042");
    assertThat(cart.getField("quantity")).isEqualTo(2);
    assertThat(cart.getField("platform")).isEqualTo("IOS");
    assertThat(quarantined()).isEmpty();
    assertThat(table.schema().findField(NewerContract.ADDED_FIELD)).isNull();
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

  @Test
  @DisplayName("[BRONZE-R6] 읽을 수 없는 메시지는 격리 출력으로 가고 유효한 메시지는 그대로 쌓이며 잡은 끝까지 돈다")
  void quarantinesUndecodableMessageAndKeepsRunning() throws Exception {
    byte[] garbage = "not-avro-1".getBytes(StandardCharsets.UTF_8);

    Table table =
        runRaw(List.of(wire(ContractFixtures.view()), garbage, wire(ContractFixtures.addToCart())));

    assertThat(read(table).stream().map(row -> row.getField("event_id")))
        .containsExactlyInAnyOrder(
            ContractFixtures.view().get("event_id"), ContractFixtures.addToCart().get("event_id"));
    List<GenericRecord> quarantined = quarantined();
    assertThat(quarantined).hasSize(1);
    GenericRecord record = quarantined.get(0);
    assertThat(record.get("reason").toString()).isEqualTo("UNDECODABLE");
    assertThat(record.get("job").toString()).isEqualTo("bronze-behavior");
    assertThat(record.get("source_topic").toString()).isEqualTo(TOPIC);
    assertThat(record.get("source_partition")).isEqualTo(1);
    assertThat(record.get("source_offset")).isEqualTo(101L);
    assertThat(record.get("source_timestamp")).isEqualTo(KAFKA_TIME.toEpochMilli());
    assertThat(record.get("source_value")).isEqualTo(ByteBuffer.wrap(garbage));
    assertThat(record.get("source_key"))
        .isEqualTo(ByteBuffer.wrap("user-1".getBytes(StandardCharsets.UTF_8)));
    assertThat(record.get("detail").toString()).contains("magic byte");
  }

  @Test
  @DisplayName("[BRONZE-R6] 없는 스키마를 가리키거나 내용이 잘린 메시지도 격리되고, 유효한 메시지만 있으면 격리가 없다")
  void quarantinesEveryKindOfUndecodableMessage() throws Exception {
    byte[] whole = wire(ContractFixtures.addToCart());
    byte[] truncated = java.util.Arrays.copyOf(whole, whole.length - 8);
    byte[] unknownSchema = ConfluentWire.encode(77, ContractFixtures.view());

    Table table = runRaw(List.of(truncated, unknownSchema, wire(ContractFixtures.view())));

    assertThat(read(table)).hasSize(1);
    assertThat(quarantined().stream().map(record -> record.get("source_offset")))
        .containsExactlyInAnyOrder(100L, 101L);

    run(ContractFixtures.all());
    assertThat(quarantined()).isEmpty();
  }

  @Test
  @DisplayName("[BRONZE-R6] 레지스트리에 닿지 못하면 메시지를 격리하지 않고 잡이 실패한다")
  void failsInsteadOfQuarantiningWhenRegistryIsUnreachable() {
    byte[] needsRegistry =
        ConfluentWire.encode(InMemorySchemas.UNREACHABLE_ID, ContractFixtures.view());

    assertThatThrownBy(() -> runRaw(List.of(needsRegistry))).isInstanceOf(Exception.class);
    assertThat(CollectingDlqSink.received()).isEmpty();
  }
}
