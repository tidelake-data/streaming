package io.tidelake.streaming.cdctables;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.cdctables.function.DecodeFunction;
import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.InMemorySchemas;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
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

/** 가짜 source와 로컬 파일의 Iceberg 테이블로 테이블 하나의 가지 전체를 미니 클러스터에서 돌린다. */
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

  /** 끝까지 돌린 뒤의 두 테이블. silver는 키 → 수 컬럼의 값, bronze는 읽은 행 전부다. */
  private record Tables(Map<String, Long> silver, List<Record> bronze, Set<String> partitions) {}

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

  private static Table create(
      HadoopCatalog catalog,
      org.apache.iceberg.catalog.TableIdentifier identifier,
      Schema schema,
      org.apache.iceberg.PartitionSpec spec) {
    IcebergTables.ensure(catalog, identifier, schema, spec);
    return catalog.loadTable(identifier);
  }

  /** 변경들을 토픽에서 온 순서대로(오프셋은 목록의 자리) 넣고 끝까지 돌린다. */
  private Tables run(
      Path directory,
      CdcTable table,
      String valueColumn,
      List<GenericRecord> changes,
      boolean injectFailure)
      throws Exception {
    FailOnce.reset(injectFailure);
    Schema bronzeSchema = table.bronzeSchema();
    Schema silverSchema = table.silverSchema();
    Table bronze;
    Table silver;
    try (HadoopCatalog catalog =
        new HadoopCatalog(
            new org.apache.hadoop.conf.Configuration(), directory.toUri().toString())) {
      bronze =
          create(
              catalog,
              table.bronzeIdentifier(),
              bronzeSchema,
              CdcTable.bronzePartitionSpec(bronzeSchema));
      silver =
          create(catalog, table.silverIdentifier(), silverSchema, CdcTable.silverPartitionSpec());
    }
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
    configuration.set(
        RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(2);
    env.enableCheckpointing(200);
    List<RowData> messages = new ArrayList<>();
    for (int i = 0; i < changes.size(); i++) {
      messages.add(Changes.message(changes.get(i), i % 3, i));
    }
    InternalTypeInfo<RowData> rawType = InternalTypeInfo.of(RawMessage.ROW_TYPE);
    DataStream<RowData> source =
        env.fromData(messages, rawType)
            .setParallelism(1)
            .map(new FailOnce(), rawType)
            .setParallelism(1);
    RowType silverType = FlinkSchemaUtil.convert(silverSchema);
    CdcTablesTopology.build(
        table,
        source,
        new DecodeFunction(
            InMemorySchemas.factory(), table, FlinkSchemaUtil.convert(bronzeSchema), silverType),
        silverType,
        TableLoader.fromHadoopTable(bronze.location()),
        TableLoader.fromHadoopTable(silver.location()));
    env.execute("cdc-tables-test");

    silver.refresh();
    bronze.refresh();
    String keyColumn = table.primaryKey().get(0);
    Map<String, Long> values = new TreeMap<>();
    int rows = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(silver).build()) {
      for (Record record : records) {
        rows++;
        values.put(record.getField(keyColumn).toString(), (Long) record.getField(valueColumn));
        assertThat(record.getField("updated_at"))
            .isEqualTo(OffsetDateTime.parse(Changes.UPDATED_AT));
      }
    }
    // 키마다 한 행이다. 같은 키의 행이 둘이면 여기서 드러난다.
    assertThat(rows).isEqualTo(values.size());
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
    return new Tables(values, history, partitions);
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
  @DisplayName("[CDC-R7] 같은 키의 변경이 위치의 역순으로 와도 위치가 큰 쪽의 값이 남는다")
  void laterPositionWinsWhenChangesArriveReversed() throws Exception {
    List<GenericRecord> reversed =
        List.of(
            Changes.order("o1", "u", 30L, 300L),
            Changes.order("o1", "c", 10L, 100L),
            Changes.order("o2", "d", 40L, 1L),
            Changes.order("o2", "c", 20L, 200L),
            Changes.order("o3", "r", null, 5L));

    Tables tables = run(warehouse, Changes.ORDERS, "amount", reversed, false);

    assertThat(tables.silver()).isEqualTo(Map.of("o1", 300L, "o3", 5L));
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
}
