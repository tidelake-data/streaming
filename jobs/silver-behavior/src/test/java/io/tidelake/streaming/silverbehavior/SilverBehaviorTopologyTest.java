package io.tidelake.streaming.silverbehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.CollectingDlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractFixtures;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.InMemorySchemas;
import io.tidelake.streaming.silverbehavior.model.Limits;
import io.tidelake.streaming.silverbehavior.rule.SilverSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.hadoop.conf.Configuration;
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

/** bronze의 행을 가짜 source로 넣고, 로컬 파일의 Iceberg 테이블로 토폴로지 전체를 미니 클러스터에서 돌린다. */
@Tag("integration")
class SilverBehaviorTopologyTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  static final Limits LIMITS =
      new Limits(Duration.ofMinutes(5), Duration.ofHours(1), Duration.ofMinutes(1));
  static final SilverBehaviorTopology.Settings SETTINGS =
      new SilverBehaviorTopology.Settings(
          InMemorySchemas.factory(), LIMITS, BronzeTableFixture.TOPIC, "commerce.behavior.dlq.v1");
  private static final Instant NOON = Instant.parse("2026-12-15T12:00:00Z");

  @TempDir Path warehouse;

  private final Schema silverSchema = SilverSchema.tableSchema(ContractFixtures.schema());

  static Table createSilver(Path warehouse, Schema silverSchema) throws Exception {
    try (HadoopCatalog catalog =
        new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
      IcebergTables.ensure(
          catalog,
          SilverBehaviorTopology.SILVER_TABLE,
          silverSchema,
          SilverSchema.partitionSpec(silverSchema));
      return catalog.loadTable(SilverBehaviorTopology.SILVER_TABLE);
    }
  }

  /** bronze의 행을 주어진 순서로 넣고 끝까지 돌린 뒤의 silver 테이블. */
  private Table run(Path directory, List<RowData> bronzeRows) throws Exception {
    CollectingDlqSink.clear();
    Table table = createSilver(directory, silverSchema);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(2);
    SilverBehaviorTopology.build(
        env.fromData(bronzeRows, InternalTypeInfo.of(BronzeTableFixture.rowType())),
        BronzeTableFixture.rowType(),
        FlinkSchemaUtil.convert(silverSchema),
        SETTINGS,
        TableLoader.fromHadoopTable(table.location()),
        new CollectingDlqSink());
    env.execute("silver-behavior-test");
    table.refresh();
    return table;
  }

  static List<Record> read(Table table) throws Exception {
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      List<Record> all = new ArrayList<>();
      records.forEach(all::add);
      return all;
    }
  }

  static List<Object> ids(Table table) throws Exception {
    return read(table).stream().map(row -> row.getField("event_id")).toList();
  }

  static List<GenericRecord> quarantined() throws Exception {
    List<GenericRecord> records = new ArrayList<>();
    for (byte[] value : CollectingDlqSink.received()) {
      Decoded decoded =
          ConfluentWire.decode(value, ContractSchemas.quarantinedRecord(), new InMemorySchemas());
      records.add(((Decoded.Event) decoded).value());
    }
    return records;
  }

  /** 발생한 지 1초 뒤에 도착한 유효한 조회 이벤트. */
  static GenericRecord view(String eventId, Instant occurredAt) {
    return ContractFixtures.with(
        ContractFixtures.with(ContractFixtures.view(), "event_id", eventId),
        "occurred_at",
        occurredAt.toEpochMilli());
  }

  static String id(int number) {
    return String.format("00000000-0000-4000-8000-%012d", number);
  }

  private static RowData arrivedAtNoon(GenericRecord event, long offset) {
    return BronzeTableFixture.row(event, 3, offset, NOON);
  }

  @Test
  @DisplayName("[SILVER-R1] bronze의 유효한 이벤트는 같은 필드 값으로 silver에 들어간다")
  void loadsValidEventsWithTheSameValues() throws Exception {
    GenericRecord cart =
        ContractFixtures.with(
            ContractFixtures.addToCart(), "occurred_at", NOON.minusSeconds(2).toEpochMilli());
    GenericRecord seen = view(id(1), NOON.minusSeconds(1));

    Table table = run(warehouse, List.of(arrivedAtNoon(cart, 100L), arrivedAtNoon(seen, 101L)));

    assertThat(table.schema().columns().stream().map(column -> column.name()))
        .contains("kafka_partition", "kafka_offset");
    Map<Object, Record> byId =
        read(table).stream().collect(Collectors.toMap(row -> row.getField("event_id"), row -> row));
    assertThat(byId).hasSize(2);
    Record row = byId.get(cart.get("event_id"));
    assertThat(row.getField("event_type")).isEqualTo("ADD_TO_CART");
    assertThat(row.getField("user_id")).isEqualTo(cart.get("user_id"));
    assertThat(row.getField("session_id")).isEqualTo(cart.get("session_id"));
    assertThat(row.getField("product_id")).isEqualTo(cart.get("product_id"));
    assertThat(row.getField("quantity")).isEqualTo(cart.get("quantity"));
    assertThat(row.getField("platform")).isEqualTo("IOS");
    assertThat(((OffsetDateTime) row.getField("occurred_at")).toInstant())
        .isEqualTo(NOON.minusSeconds(2));
    assertThat(row.getField("kafka_partition")).isEqualTo(3);
    assertThat(row.getField("kafka_offset")).isEqualTo(100L);
    assertThat(byId.get(id(1)).getField("quantity")).isNull();
    assertThat(quarantined()).isEmpty();
  }

  @Test
  @DisplayName("[SILVER-R9] silver 행의 kafka_timestamp는 bronze의 그 행이 도착한 시각과 같다")
  void carriesTheArrivalTimeOfTheBronzeRow() throws Exception {
    Instant earlier = NOON.minus(Duration.ofMinutes(7));
    List<RowData> rows =
        List.of(
            BronzeTableFixture.row(view(id(1), earlier.minusSeconds(1)), 0, 1L, earlier),
            BronzeTableFixture.row(view(id(2), NOON.minusSeconds(1)), 0, 2L, NOON));

    Table table = run(warehouse, rows);

    Map<Object, Instant> arrivedAt =
        read(table).stream()
            .collect(
                Collectors.toMap(
                    row -> row.getField("event_id"),
                    row -> ((OffsetDateTime) row.getField("kafka_timestamp")).toInstant()));
    assertThat(arrivedAt).containsOnly(Map.entry(id(1), earlier), Map.entry(id(2), NOON));
  }

  @Test
  @DisplayName("[SILVER-R5] [SILVER-R4] 규칙별 위반 이벤트는 silver에 없고 격리 출력에 해당 사유로 하나씩 있다")
  void quarantinesEachViolationWithItsReason() throws Exception {
    GenericRecord valid = view(id(1), NOON.minusSeconds(1));
    GenericRecord noProduct =
        ContractFixtures.with(
            ContractFixtures.with(view(id(2), NOON), "event_type", "CLICK"), "product_id", null);
    GenericRecord noQuantity =
        ContractFixtures.with(
            ContractFixtures.with(view(id(3), NOON), "event_type", "ADD_TO_CART"), "quantity", 0);
    GenericRecord future = view(id(4), NOON.plus(Duration.ofDays(1)));
    GenericRecord late = view(id(5), NOON.minus(Duration.ofHours(2)));

    Table table =
        run(
            warehouse,
            List.of(
                arrivedAtNoon(valid, 10L),
                arrivedAtNoon(noProduct, 11L),
                arrivedAtNoon(noQuantity, 12L),
                arrivedAtNoon(future, 13L),
                arrivedAtNoon(late, 14L)));

    assertThat(ids(table)).containsExactly(id(1));
    Map<String, GenericRecord> byReason =
        quarantined().stream()
            .collect(Collectors.toMap(record -> record.get("reason").toString(), record -> record));
    assertThat(byReason.keySet())
        .containsExactlyInAnyOrder(
            "MISSING_PRODUCT", "INVALID_QUANTITY", "FUTURE_TIMESTAMP", "LATE");
    assertThat(byReason.get("MISSING_PRODUCT").get("source_offset")).isEqualTo(11L);
    assertThat(byReason.get("INVALID_QUANTITY").get("source_offset")).isEqualTo(12L);
    assertThat(byReason.get("FUTURE_TIMESTAMP").get("source_offset")).isEqualTo(13L);
    GenericRecord lateRecord = byReason.get("LATE");
    assertThat(lateRecord.get("source_offset")).isEqualTo(14L);
    assertThat(lateRecord.get("source_partition")).isEqualTo(3);
    assertThat(lateRecord.get("source_topic").toString()).isEqualTo(BronzeTableFixture.TOPIC);
    assertThat(lateRecord.get("source_timestamp")).isEqualTo(NOON.toEpochMilli());
    assertThat(lateRecord.get("job").toString()).isEqualTo("silver-behavior");
    // 원본은 bronze의 행이다. 바이트를 다시 싣지 않는다.
    assertThat(lateRecord.get("source_value")).isNull();
    assertThat(lateRecord.get("source_key")).isNull();
  }

  @Test
  @DisplayName(
      "[SILVER-R11] 종류를 모르는 이벤트는 silver에 없고 UNKNOWN_EVENT_TYPE으로 격리된다. platform의 UNKNOWN은 들어간다")
  void quarantinesUnknownEventTypeButKeepsUnknownPlatform() throws Exception {
    GenericRecord unknownType =
        ContractFixtures.with(view(id(1), NOON.minusSeconds(1)), "event_type", "UNKNOWN");
    GenericRecord unknownPlatform =
        ContractFixtures.with(view(id(2), NOON.minusSeconds(1)), "platform", "UNKNOWN");

    Table table =
        run(
            warehouse,
            List.of(arrivedAtNoon(unknownType, 20L), arrivedAtNoon(unknownPlatform, 21L)));

    assertThat(ids(table)).containsExactly(id(2));
    List<GenericRecord> records = quarantined();
    assertThat(records).hasSize(1);
    assertThat(records.get(0).get("reason").toString()).isEqualTo("UNKNOWN_EVENT_TYPE");
    assertThat(records.get(0).get("source_offset")).isEqualTo(20L);
    assertThat(records.get(0).get("job").toString()).isEqualTo("silver-behavior");
  }

  @Test
  @DisplayName("[SILVER-R2] 같은 event_id가 사이에 다른 이벤트를 두고 세 번 들어와도 silver에는 한 행이다")
  void keepsOneRowForARepeatedEvent() throws Exception {
    GenericRecord repeated = view(id(1), NOON.minusSeconds(3));
    List<RowData> rows =
        List.of(
            arrivedAtNoon(repeated, 1L),
            arrivedAtNoon(view(id(2), NOON.minusSeconds(2)), 2L),
            arrivedAtNoon(repeated, 3L),
            arrivedAtNoon(view(id(3), NOON.minusSeconds(1)), 4L),
            arrivedAtNoon(repeated, 5L));

    Table table = run(warehouse, rows);

    assertThat(ids(table)).containsExactlyInAnyOrder(id(1), id(2), id(3));
    // 중복은 불량이 아니다. 격리하지 않는다.
    assertThat(quarantined()).isEmpty();
  }

  @Test
  @DisplayName("[SILVER-R3] 같은 100건을 발생 순서대로, 역순으로, 섞어서 넣어도 silver의 event_id 집합이 같다")
  void resultDoesNotDependOnArrivalOrder() throws Exception {
    List<RowData> inOrder = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      // 30초 간격으로 발생해 50분에 걸친다. 모두 정오에 도착해 판정 기간(1시간) 안이다.
      Instant occurredAt = NOON.minus(Duration.ofMinutes(50)).plusSeconds(30L * i);
      inOrder.add(arrivedAtNoon(view(id(i), occurredAt), i));
    }
    List<RowData> reversed = new ArrayList<>(inOrder);
    Collections.reverse(reversed);
    List<RowData> shuffled = new ArrayList<>(inOrder);
    Collections.shuffle(shuffled, new Random(7));

    Set<Object> first = Set.copyOf(ids(run(warehouse.resolve("in-order"), inOrder)));
    Set<Object> second = Set.copyOf(ids(run(warehouse.resolve("reversed"), reversed)));
    List<Object> third = ids(run(warehouse.resolve("shuffled"), shuffled));

    assertThat(first).hasSize(100);
    assertThat(second).isEqualTo(first);
    assertThat(third).hasSize(100).containsExactlyInAnyOrderElementsOf(first);
  }
}
