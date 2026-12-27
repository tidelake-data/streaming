package io.tidelake.streaming.cdctables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.cdctables.function.DecodeFunction;
import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.cdctables.rule.ChangeRules;
import io.tidelake.streaming.connectors.CollectingDlqSink;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.Decoded;
import io.tidelake.streaming.serialization.InMemorySchemas;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.iceberg.FileScanTask;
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

/** 가짜 source와 격리 sink, 로컬 파일의 Iceberg 테이블로 잡 전체를 미니 클러스터에서 돌린다. */
@Tag("integration")
class CdcTablesTopologyTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  private static final int KEYS = 120;

  @TempDir Path warehouse;

  /** 테스트가 달라지는 값만 넘겨 변경 레코드를 만든다(키, 종류, 위치, 수 컬럼의 값). */
  private interface Maker {
    GenericRecord make(String key, String op, Long lsn, long value);
  }

  /** 원천 테이블 하나의 입력. 메시지는 토픽에서 온 순서이고 수 컬럼은 silver에서 키마다 읽을 값이다. */
  private record Input(CdcTable table, String valueColumn, List<RowData> messages) {}

  /** 끝까지 돌린 뒤의 두 테이블. silver는 키 → 수 컬럼의 값과 행 전부, bronze는 읽은 행 전부다. */
  private record Tables(
      Map<String, Long> silver,
      List<Record> silverRows,
      List<Record> bronze,
      Set<String> partitions) {}

  /** 테이블마다의 결과(입력 순서)와 격리 sink가 받은 격리 레코드. */
  private record Result(List<Tables> tables, List<GenericRecord> quarantined) {
    Tables only() {
      return tables.get(0);
    }
  }

  /** 체크포인트가 한 번 끝나고 정해진 건수를 넘긴 뒤 한 번만 실패한다. 다시 시작한 뒤에는 통과시킨다. */
  private static final class FailOnce implements MapFunction<RowData, RowData>, CheckpointListener {
    private static final long serialVersionUID = 1L;
    static final AtomicBoolean ARMED = new AtomicBoolean();
    static final AtomicBoolean CHECKPOINTED = new AtomicBoolean();
    static final AtomicInteger FAILURES = new AtomicInteger();
    private static final int AFTER = 150;
    private int seen;

    static void reset(boolean armed) {
      ARMED.set(armed);
      CHECKPOINTED.set(false);
      FAILURES.set(0);
    }

    @Override
    public RowData map(RowData value) throws Exception {
      seen++;
      // 체크포인트가 읽는 도중에 끝나도록 천천히 흘린다.
      Thread.sleep(2);
      if (seen > AFTER && CHECKPOINTED.get() && ARMED.compareAndSet(true, false)) {
        FAILURES.incrementAndGet();
        throw new IllegalStateException("injected failure after a checkpoint");
      }
      return value;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      CHECKPOINTED.set(true);
    }
  }

  /** 진입점과 같이 테이블을 준비하고, 원천 테이블마다 가지를 붙이고, 격리 스트림을 sink 하나로 모아 끝까지 돌린다. */
  private Result run(Path directory, List<Input> inputs, boolean injectFailure) throws Exception {
    FailOnce.reset(injectFailure);
    CollectingDlqSink.clear();
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
    configuration.set(
        RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(2);
    env.enableCheckpointing(200);
    InternalTypeInfo<RowData> rawType = InternalTypeInfo.of(RawMessage.ROW_TYPE);
    List<Table[]> created = new ArrayList<>();
    List<DataStream<byte[]>> quarantined = new ArrayList<>();
    try (HadoopCatalog catalog =
        new HadoopCatalog(
            new org.apache.hadoop.conf.Configuration(), directory.toUri().toString())) {
      for (Input input : inputs) {
        CdcTable table = input.table();
        CdcTablesTopology.Schemas schemas = CdcTablesTopology.prepare(catalog, table);
        Table bronze = catalog.loadTable(table.bronzeIdentifier());
        Table silver = catalog.loadTable(table.silverIdentifier());
        created.add(new Table[] {bronze, silver});
        DataStream<RowData> source =
            env.fromData(input.messages(), rawType)
                .setParallelism(1)
                .map(new FailOnce(), rawType)
                .setParallelism(1);
        RowType silverType = FlinkSchemaUtil.convert(schemas.silver());
        quarantined.add(
            CdcTablesTopology.build(
                table,
                source,
                new DecodeFunction(
                    CdcSchemas.factory(),
                    table,
                    FlinkSchemaUtil.convert(schemas.bronze()),
                    silverType,
                    new DecodeFunction.DlqRoute(CdcSchemas.DLQ_TOPIC, CdcTablesTopology.JOB)),
                silverType,
                TableLoader.fromHadoopTable(bronze.location()),
                TableLoader.fromHadoopTable(silver.location())));
      }
    }
    CdcTablesTopology.quarantine(quarantined, new CollectingDlqSink());
    env.execute("cdc-tables-test");

    List<Tables> results = new ArrayList<>();
    for (int i = 0; i < inputs.size(); i++) {
      results.add(read(inputs.get(i), created.get(i)[0], created.get(i)[1]));
    }
    return new Result(results, quarantinedRecords());
  }

  /** 테이블 하나에 변경들을 토픽에서 온 순서대로(오프셋은 목록의 자리) 넣고 끝까지 돌린다. */
  private Tables run(
      Path directory,
      CdcTable table,
      String valueColumn,
      List<GenericRecord> changes,
      boolean injectFailure)
      throws Exception {
    return run(directory, List.of(new Input(table, valueColumn, messages(changes))), injectFailure)
        .only();
  }

  private static Tables read(Input input, Table bronze, Table silver) throws Exception {
    silver.refresh();
    bronze.refresh();
    String keyColumn = input.table().primaryKey().get(0);
    Map<String, Long> values = new TreeMap<>();
    List<Record> silverRows = new ArrayList<>();
    try (CloseableIterable<Record> records = IcebergGenerics.read(silver).build()) {
      for (Record record : records) {
        silverRows.add(record);
        values.put(
            record.getField(keyColumn).toString(), (Long) record.getField(input.valueColumn()));
        assertThat(record.getField("updated_at"))
            .isEqualTo(OffsetDateTime.parse(Changes.UPDATED_AT));
      }
    }
    // 키마다 한 행이다. 같은 키의 행이 둘이면 여기서 드러난다.
    assertThat(silverRows).hasSize(values.size());
    List<Record> history = new ArrayList<>();
    try (CloseableIterable<Record> records = IcebergGenerics.read(bronze).build()) {
      records.forEach(history::add);
    }
    Set<String> partitions = new HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = bronze.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        partitions.add(task.file().partition().toString());
      }
    }
    return new Tables(values, silverRows, history, partitions);
  }

  /** 격리 sink가 받은 값을 격리 레코드로 읽는다. 읽지 못하면 격리 토픽의 형식이 틀린 것이다. */
  private static List<GenericRecord> quarantinedRecords() throws Exception {
    List<GenericRecord> records = new ArrayList<>();
    for (byte[] value : CollectingDlqSink.received()) {
      Decoded decoded =
          ConfluentWire.decode(value, ContractSchemas.quarantinedRecord(), new CdcSchemas());
      assertThat(decoded).isInstanceOf(Decoded.Event.class);
      records.add(((Decoded.Event) decoded).value());
    }
    return records;
  }

  private static List<RowData> messages(List<GenericRecord> changes) {
    List<RowData> messages = new ArrayList<>();
    for (int i = 0; i < changes.size(); i++) {
      messages.add(Changes.message(changes.get(i), i % 3, i));
    }
    return messages;
  }

  /** 키와 값을 그대로 가진 메시지. 파티션은 오프셋에서 정한다. */
  private static RowData raw(String key, byte[] value, long offset) {
    return RawMessage.toRow(
        key == null ? null : key.getBytes(StandardCharsets.UTF_8),
        value,
        (int) (offset % 3),
        offset,
        Changes.KAFKA_TIME);
  }

  private static String id(int number) {
    return String.format("key-%06d", number);
  }

  /**
   * 키마다 삽입, 수정 둘을 넣고 셋 중 하나는 지운다. 위치는 뒤로 갈수록 크다.
   *
   * @return 변경 목록. 끝난 뒤 남아야 하는 것은 3으로 나눠 떨어지지 않는 번호의 키이고 값은 번호 + 2다
   */
  private static List<GenericRecord> history(Maker maker) {
    List<GenericRecord> changes = new ArrayList<>();
    long lsn = 1000;
    for (int round = 0; round < 3; round++) {
      for (int number = 0; number < KEYS; number++) {
        changes.add(maker.make(id(number), round == 0 ? "c" : "u", lsn++, number + round));
      }
    }
    for (int number = 0; number < KEYS; number += 3) {
      changes.add(maker.make(id(number), "d", lsn++, number + 2));
    }
    return changes;
  }

  private static Map<String, Long> expected() {
    Map<String, Long> values = new TreeMap<>();
    for (int number = 0; number < KEYS; number++) {
      if (number % 3 != 0) {
        values.put(id(number), number + 2L);
      }
    }
    return values;
  }

  private static Set<Long> offsets(List<Record> bronze) {
    Set<Long> offsets = new HashSet<>();
    for (Record record : bronze) {
      offsets.add((Long) record.getField("kafka_offset"));
    }
    return offsets;
  }

  private static Map<Long, GenericRecord> byOffset(List<GenericRecord> quarantined) {
    Map<Long, GenericRecord> records = new TreeMap<>();
    quarantined.forEach(record -> records.put((Long) record.get("source_offset"), record));
    return records;
  }

  private static byte[] bytes(Object value) {
    ByteBuffer buffer = ((ByteBuffer) value).duplicate();
    byte[] bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    return bytes;
  }

  @Test
  @DisplayName("[CDC-R7] 상품의 삽입·수정·삭제가 섞여 오면 키마다 마지막 값만 남고 삭제된 키는 없다")
  void keepsTheLastValuePerProductAndRemovesDeleted() throws Exception {
    Tables tables = run(warehouse, Changes.PRODUCTS, "price", history(Changes::product), false);

    assertThat(tables.silver()).isEqualTo(expected());
  }

  @Test
  @DisplayName("[CDC-R7] 주문도 같은 가지로 키마다 마지막 값만 남고 삭제된 키는 없다")
  void keepsTheLastValuePerOrderAndRemovesDeleted() throws Exception {
    Tables tables = run(warehouse, Changes.ORDERS, "amount", history(Changes::order), false);

    assertThat(tables.silver()).isEqualTo(expected());
  }

  @Test
  @DisplayName("[CDC-R7] 같은 키의 변경이 위치의 역순으로 와도 위치가 큰 쪽의 값이 남고, 위치가 없는 변경은 silver에 반영하지 않는다")
  void laterPositionWinsWhenChangesArriveReversed() throws Exception {
    List<GenericRecord> reversed =
        List.of(
            Changes.order("o1", "u", 30L, 300L),
            Changes.order("o1", "c", 10L, 100L),
            Changes.order("o2", "d", 40L, 1L),
            Changes.order("o2", "c", 20L, 200L),
            Changes.order("o3", "r", null, 5L));

    Result result =
        run(warehouse, List.of(new Input(Changes.ORDERS, "amount", messages(reversed))), false);

    // 위치가 없는 변경은 예전에는 위치 0으로 반영됐다. 순서를 판정할 수 없으므로 격리한다(CDCOPS-R2).
    assertThat(result.only().silver()).isEqualTo(Map.of("o1", 300L));
    assertThat(result.quarantined())
        .singleElement()
        .satisfies(record -> {
          assertThat(record.get("reason")).hasToString(ChangeRules.MISSING_POSITION);
          assertThat(record.get("source_offset")).isEqualTo(4L);
        });
  }

  @Test
  @DisplayName("[BRONZE-R10] bronze에는 레코드마다 한 행이 있고, 삭제와 뒤늦게 온 옛 변경도 값 그대로 남는다")
  void bronzeKeepsEveryRecord() throws Exception {
    List<GenericRecord> changes =
        List.of(
            Changes.product("p1", "c", 10L, 100L),
            Changes.product("p1", "u", 30L, 300L),
            Changes.product("p1", "u", 20L, 200L),
            Changes.product("p1", "d", 40L, 300L));

    Tables tables = run(warehouse, Changes.PRODUCTS, "price", changes, false);

    assertThat(tables.silver()).isEmpty();
    assertThat(tables.bronze()).hasSize(4);
    assertThat(offsets(tables.bronze())).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
    Map<Long, Record> byOffset = new TreeMap<>();
    tables.bronze().forEach(record -> byOffset.put((Long) record.getField("kafka_offset"), record));
    assertThat(byOffset.values().stream().map(record -> record.getField("op").toString()))
        .containsExactly("c", "u", "u", "d");
    assertThat(byOffset.values().stream().map(record -> record.getField("source_lsn")))
        .containsExactly(10L, 30L, 20L, 40L);
    Record last = byOffset.get(3L);
    assertThat(last.getField("product_id")).hasToString("p1");
    assertThat(last.getField("price")).isEqualTo(300L);
    assertThat(last.getField("updated_at")).hasToString(Changes.UPDATED_AT);
    assertThat(last.getField("source_ts_ms")).isEqualTo(Changes.COMMITTED_MS);
    assertThat(last.getField("kafka_partition")).isEqualTo(0);
    assertThat(last.getField("kafka_timestamp"))
        .isEqualTo(Changes.KAFKA_TIME.atOffset(ZoneOffset.UTC));
  }

  @Test
  @DisplayName("[BRONZE-R11] 커밋 시각이 UTC 자정의 앞과 뒤인 레코드는 서로 다른 파티션에 들어간다")
  void recordsAcrossMidnightGoToDifferentPartitions() throws Exception {
    GenericRecord before = Changes.order("o1", "c", 10L, 100L);
    before.put("source_ts_ms", Instant.parse("2026-12-23T23:59:59.999Z").toEpochMilli());
    GenericRecord after = Changes.order("o2", "c", 20L, 200L);
    after.put("source_ts_ms", Instant.parse("2026-12-24T00:00:00Z").toEpochMilli());
    GenericRecord sameDay = Changes.order("o3", "c", 30L, 300L);
    sameDay.put("source_ts_ms", Instant.parse("2026-12-24T12:00:00Z").toEpochMilli());

    Tables tables =
        run(warehouse, Changes.ORDERS, "amount", List.of(before, after, sameDay), false);

    assertThat(tables.bronze()).hasSize(3);
    assertThat(tables.partitions()).hasSize(2);
  }

  @Test
  @DisplayName("[CDC-R7] 체크포인트 뒤 실패로 다시 시작해도 silver의 결과가 실패 없는 실행과 같다")
  void restartFromCheckpointGivesTheSameTable() throws Exception {
    List<GenericRecord> changes = history(Changes::product);
    Tables steady = run(warehouse.resolve("steady"), Changes.PRODUCTS, "price", changes, false);
    assertThat(FailOnce.FAILURES).hasValue(0);

    Tables restarted =
        run(warehouse.resolve("restarted"), Changes.PRODUCTS, "price", changes, true);

    assertThat(FailOnce.FAILURES).hasValue(1);
    assertThat(steady.silver()).isEqualTo(expected());
    assertThat(restarted.silver()).isEqualTo(expected());
    // bronze는 다시 시작해도 레코드마다 한 행이다. 빠지거나 두 번 들어간 것이 없다.
    assertThat(steady.bronze()).hasSize(changes.size());
    assertThat(restarted.bronze()).hasSize(changes.size());
    assertThat(offsets(restarted.bronze())).hasSize(changes.size());
  }

  @Test
  @DisplayName(
      "[CDCOPS-R1] 형식 표시가 없는 값, 등록되지 않은 스키마 번호의 값, 잘린 값은 잡을 멈추지 않고 키·값 바이트와 함께 UNDECODABLE로 격리된다")
  void undecodableRecordsAreQuarantinedWithTheirBytes() throws Exception {
    byte[] valid = Changes.wire(Changes.product("p9", "c", 50L, 900L));
    byte[] notAvro = "not-avro".getBytes(StandardCharsets.UTF_8);
    byte[] unregistered = valid.clone();
    unregistered[4] = 99;
    byte[] truncated = Arrays.copyOf(valid, valid.length / 2);
    List<RowData> messages =
        List.of(
            raw("p1", Changes.wire(Changes.product("p1", "c", 10L, 100L)), 0),
            raw("fault-7-1", notAvro, 1),
            raw("fault-7-2", unregistered, 2),
            raw("fault-7-3", truncated, 3),
            raw("p2", Changes.wire(Changes.product("p2", "c", 11L, 200L)), 4));

    Result result = run(warehouse, List.of(new Input(Changes.PRODUCTS, "price", messages)), false);

    assertThat(result.only().silver()).isEqualTo(Map.of("p1", 100L, "p2", 200L));
    assertThat(offsets(result.only().bronze())).containsExactlyInAnyOrder(0L, 4L);
    Map<Long, GenericRecord> quarantined = byOffset(result.quarantined());
    assertThat(quarantined).containsOnlyKeys(1L, 2L, 3L);
    Map<Long, byte[]> values = Map.of(1L, notAvro, 2L, unregistered, 3L, truncated);
    quarantined.forEach((offset, record) -> {
      assertThat(record.get("reason")).hasToString("UNDECODABLE");
      assertThat(record.get("job")).hasToString("cdc-tables");
      assertThat(record.get("source_topic")).hasToString(Changes.PRODUCTS.topic());
      assertThat(record.get("source_partition")).isEqualTo((int) (offset % 3));
      assertThat(record.get("source_timestamp")).isEqualTo(Changes.KAFKA_TIME.toEpochMilli());
      assertThat(record.get("detail").toString()).isNotBlank();
      assertThat(bytes(record.get("source_key")))
          .isEqualTo(("fault-7-" + offset).getBytes(StandardCharsets.UTF_8));
      assertThat(bytes(record.get("source_value"))).isEqualTo(values.get(offset));
    });
  }

  @Test
  @DisplayName("[CDCOPS-R1] 레지스트리에 닿지 못하면 격리하지 않고 잡이 실패한다")
  void unreachableRegistryFailsTheJobWithoutQuarantine() {
    byte[] value = Changes.wire(Changes.product("p1", "c", 10L, 100L));
    value[4] = (byte) InMemorySchemas.UNREACHABLE_ID;
    value[3] = (byte) (InMemorySchemas.UNREACHABLE_ID >> 8);
    List<RowData> messages = List.of(raw("p1", value, 0));

    assertThatThrownBy(
            () -> run(warehouse, List.of(new Input(Changes.PRODUCTS, "price", messages)), false))
        .isInstanceOf(Exception.class);
    assertThat(CollectingDlqSink.received()).isEmpty();
  }

  @Test
  @DisplayName("[CDCOPS-R1] 여러 원천 테이블의 격리 레코드가 격리 sink 하나로 모인다")
  void quarantineOfEveryTableGoesToOneSink() throws Exception {
    byte[] garbage = "garbage".getBytes(StandardCharsets.UTF_8);
    Result result =
        run(
            warehouse,
            List.of(
                new Input(
                    Changes.PRODUCTS,
                    "price",
                    List.of(
                        raw("p1", Changes.wire(Changes.product("p1", "c", 10L, 100L)), 0),
                        raw("fault-7-1", garbage, 1))),
                new Input(
                    Changes.ORDERS,
                    "amount",
                    List.of(
                        raw("fault-7-2", garbage, 0),
                        raw("o1", Changes.wire(Changes.order("o1", "c", 10L, 100L)), 1)))),
            false);

    assertThat(result.tables().get(0).silver()).isEqualTo(Map.of("p1", 100L));
    assertThat(result.tables().get(1).silver()).isEqualTo(Map.of("o1", 100L));
    assertThat(result.quarantined().stream().map(record -> record.get("source_topic").toString()))
        .containsExactlyInAnyOrder(Changes.PRODUCTS.topic(), Changes.ORDERS.topic());
  }

  @Test
  @DisplayName(
      "[CDCOPS-R2] 규칙을 어긴 레코드는 bronze와 silver에 들어가지 않고 사유와 원본 바이트와 함께 격리되며, 같은 키의 정상 레코드는 반영된다")
  void ruleViolationsAreQuarantinedAndValidChangesOfTheSameKeyApply() throws Exception {
    GenericRecord badTime = Changes.order("o1", "u", 30L, 3_000L);
    badTime.put("ordered_at", "yesterday");
    List<GenericRecord> changes =
        List.of(
            Changes.order("o1", "c", 10L, 100L),
            Changes.order("o1", "x", 20L, 2_000L),
            Changes.order("o1", null, 21L, 2_100L),
            Changes.order("o1", "u", null, 9_999L),
            badTime,
            Changes.order("o1", "u", 25L, 250L));
    List<RowData> messages = new ArrayList<>();
    for (int i = 0; i < changes.size(); i++) {
      messages.add(raw("o1", Changes.wire(changes.get(i)), i));
    }

    Result result = run(warehouse, List.of(new Input(Changes.ORDERS, "amount", messages)), false);

    // 위치 30의 위반 레코드가 반영됐다면 위치 25의 정상 레코드가 밀려 값이 3,000이 됐다.
    assertThat(result.only().silver()).isEqualTo(Map.of("o1", 250L));
    assertThat(offsets(result.only().bronze())).containsExactlyInAnyOrder(0L, 5L);
    Map<Long, GenericRecord> quarantined = byOffset(result.quarantined());
    assertThat(quarantined).containsOnlyKeys(1L, 2L, 3L, 4L);
    assertThat(quarantined.values().stream().map(record -> record.get("reason").toString()))
        .containsExactly(
            ChangeRules.UNKNOWN_OP,
            ChangeRules.UNKNOWN_OP,
            ChangeRules.MISSING_POSITION,
            ChangeRules.INVALID_TIMESTAMP);
    quarantined.forEach((offset, record) -> {
      assertThat(record.get("job")).hasToString("cdc-tables");
      assertThat(record.get("source_topic")).hasToString(Changes.ORDERS.topic());
      assertThat(record.get("detail").toString()).isNotBlank();
      assertThat(bytes(record.get("source_key"))).isEqualTo("o1".getBytes(StandardCharsets.UTF_8));
      assertThat(bytes(record.get("source_value")))
          .isEqualTo(Changes.wire(changes.get(offset.intValue())));
    });
  }

  @Test
  @DisplayName(
      "[BRONZE-R10] 격리하지 않은 레코드만 bronze에 한 건마다 한 행으로 쌓이고, bronze와 격리의 위치는 겹치지 않으며 합하면 들어온 레코드 전부다")
  void bronzeAndQuarantineSplitEveryRecord() throws Exception {
    List<GenericRecord> changes = history(Changes::product);
    List<RowData> messages = new ArrayList<>();
    Set<Long> faults = new HashSet<>();
    long offset = 0;
    for (int i = 0; i < changes.size(); i++) {
      if (i % 40 == 7) {
        messages.add(raw("fault-" + i, "bad".getBytes(StandardCharsets.UTF_8), offset));
        faults.add(offset++);
      } else if (i % 40 == 23) {
        messages.add(raw("fault-" + i, Changes.wire(Changes.product("x", "u", null, 1L)), offset));
        faults.add(offset++);
      }
      messages.add(raw(null, Changes.wire(changes.get(i)), offset++));
    }

    Result result = run(warehouse, List.of(new Input(Changes.PRODUCTS, "price", messages)), false);

    Set<Long> bronze = offsets(result.only().bronze());
    Set<Long> quarantined = byOffset(result.quarantined()).keySet();
    assertThat(result.only().bronze()).hasSize(changes.size());
    assertThat(result.quarantined()).hasSize(faults.size());
    assertThat(quarantined).isEqualTo(faults).doesNotContainAnyElementsOf(bronze);
    Set<Long> all = new HashSet<>(bronze);
    all.addAll(quarantined);
    assertThat(all).hasSize(messages.size());
    assertThat(result.only().silver()).isEqualTo(expected());
  }

  @Test
  @DisplayName(
      "[CDCOPS-R7] 계약에 null 허용 컬럼이 더해진 잡은 시작할 때 bronze와 silver에 그 컬럼을 더하고, 그 컬럼이 없는 레코드는 null로 쌓는다")
  void newNullableColumnIsAddedAndOldRecordsAreNull() throws Exception {
    run(
        warehouse,
        Changes.PRODUCTS,
        "price",
        List.of(Changes.product("p1", "c", 10L, 100L)),
        false);
    CdcTable newer = NewerSources.productsTable();
    List<RowData> messages =
        List.of(
            raw("p2", Changes.wire(Changes.product("p2", "c", 20L, 200L)), 0),
            raw(
                "p3",
                ConfluentWire.encode(
                    CdcSchemas.NEWER_PRODUCT_CHANGE_ID,
                    NewerSources.product("p3", "c", 30L, 300L, "new")),
                1));

    Result result = run(warehouse, List.of(new Input(newer, "price", messages)), false);

    assertThat(result.quarantined()).isEmpty();
    Tables tables = result.only();
    assertThat(tables.silver()).isEqualTo(Map.of("p1", 100L, "p2", 200L, "p3", 300L));
    Map<String, Object> expected = new TreeMap<>();
    expected.put("p1", null);
    expected.put("p2", null);
    expected.put("p3", "new");
    assertThat(notes(tables.silverRows())).isEqualTo(expected);
    assertThat(notes(tables.bronze())).isEqualTo(expected);
  }

  /** 상품 키 → 새 컬럼의 값. 테이블에 그 컬럼이 없으면 실패한다. */
  private static Map<String, Object> notes(List<Record> rows) {
    Map<String, Object> notes = new TreeMap<>();
    for (Record record : rows) {
      assertThat(record.struct().field(NewerSources.ADDED_COLUMN)).isNotNull();
      notes.put(
          record.getField("product_id").toString(), record.getField(NewerSources.ADDED_COLUMN));
    }
    return notes;
  }
}
