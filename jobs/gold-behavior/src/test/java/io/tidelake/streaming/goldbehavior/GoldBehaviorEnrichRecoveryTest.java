package io.tidelake.streaming.goldbehavior;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.addToCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.arrivedAt;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.order;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.orderDeleted;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.product;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.productDeleted;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.OrderChange;
import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.ProductChange;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * 실제 Iceberg source로 silver와 bronze의 CDC 테이블 둘을 이어 읽는다. 체크포인트 뒤에 실패를 일으켜 다시 시작하게 하고(ENRICHOPS-R3),
 * CDC 입력이 언제나 유휴라 결합의 워터마크가 이벤트에서만 오는지(ENRICH-R7, 설계 014의 "구현 첫 순서에서 확인할 것") 본다.
 */
@Tag("integration")
class GoldBehaviorEnrichRecoveryTest {
  private static final InMemoryReporter REPORTER = InMemoryReporter.createWithRetainedMetrics();

  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .setConfiguration(REPORTER.addToConfiguration(new Configuration()))
              .build());

  private static final int PER_SNAPSHOT = 200;
  private static final Duration TIMEOUT = Duration.ofSeconds(90);

  @TempDir Path warehouse;

  /** 체크포인트가 한 번 끝나고 정해진 건수를 넘긴 뒤 한 번만 실패한다. */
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
    public RowData map(RowData row) throws Exception {
      seen++;
      Thread.sleep(2);
      if (seen > AFTER && CHECKPOINTED.get() && ARMED.compareAndSet(true, false)) {
        FAILURES.incrementAndGet();
        throw new IllegalStateException("injected failure after a checkpoint");
      }
      return row;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      CHECKPOINTED.set(true);
    }
  }

  /** 테스트 하나가 쓰는 세 입력 테이블. */
  private record Inputs(Table silver, Table products, Table orders) {}

  private static Inputs createInputs(Path directory) throws Exception {
    try (HadoopCatalog catalog =
        new HadoopCatalog(
            new org.apache.hadoop.conf.Configuration(), directory.toUri().toString())) {
      return new Inputs(
          create(catalog, GoldBehaviorTopology.SILVER_TABLE, SilverTableFixture.schema()),
          create(
              catalog,
              GoldBehaviorTopology.PRODUCTS_TABLE,
              CdcBronzeTableFixture.schema(CdcBronzeTableFixture.PRODUCTS)),
          create(
              catalog,
              GoldBehaviorTopology.ORDERS_TABLE,
              CdcBronzeTableFixture.schema(CdcBronzeTableFixture.ORDERS)));
    }
  }

  private static Table create(HadoopCatalog catalog, TableIdentifier id, Schema schema) {
    IcebergTables.ensure(catalog, id, schema, PartitionSpec.unpartitioned());
    return catalog.loadTable(id);
  }

  /** 앞 단계 잡이 한 번 커밋한 것처럼 행들을 스냅숏 하나로 쌓는다. */
  private static void append(Table table, List<RowData> rows, RowType type) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    FlinkSink.forRowData(env.fromData(rows, InternalTypeInfo.of(type)))
        .tableLoader(TableLoader.fromHadoopTable(table.location()))
        .writeParallelism(1)
        .append();
    env.execute("append-snapshot");
  }

  private static void appendEvents(Table silver, List<BehaviorEvent> events) throws Exception {
    append(
        silver,
        events.stream().map(SilverTableFixture::row).toList(),
        SilverTableFixture.rowType());
  }

  private static void appendProducts(Table products, List<ProductChange> changes) throws Exception {
    append(
        products,
        changes.stream().map(CdcBronzeTableFixture::row).toList(),
        CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.PRODUCTS));
  }

  private static void appendOrders(Table orders, List<OrderChange> changes) throws Exception {
    append(
        orders,
        changes.stream().map(CdcBronzeTableFixture::row).toList(),
        CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.ORDERS));
  }

  /** 세 source를 실제 Iceberg source로 잇고 잡을 띄운다. silver 쪽에만 실패를 넣는다. */
  private static JobClient start(Inputs inputs, Path directory, int parallelism) throws Exception {
    GoldBehaviorTopology.Targets targets = GoldTableFixture.create(directory);
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
    configuration.set(
        RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(parallelism);
    env.enableCheckpointing(200);
    Duration monitor = Duration.ofMillis(300);
    RowType silverType = SilverTableFixture.rowType();
    DataStream<RowData> silverRows =
        GoldBehaviorTopology.read(
                env,
                GoldBehaviorTopology.source(
                    TableLoader.fromHadoopTable(inputs.silver().location()), monitor),
                silverType)
            .map(new FailOnce(), InternalTypeInfo.of(silverType))
            .setParallelism(1);
    GoldBehaviorTopology.build(
        silverRows,
        silverType,
        new GoldBehaviorTopology.Cdc(
            cdc(env, inputs.products(), CdcBronzeTableFixture.PRODUCTS, monitor),
            CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.PRODUCTS),
            cdc(env, inputs.orders(), CdcBronzeTableFixture.ORDERS, monitor),
            CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.ORDERS)),
        GoldBehaviorTopologyTest.SETTINGS,
        targets);
    return env.executeAsync("gold-behavior-enrich-recovery-test");
  }

  private static DataStream<RowData> cdc(
      StreamExecutionEnvironment env, Table table, String source, Duration monitor) {
    return GoldBehaviorTopology.readCdc(
        env,
        GoldBehaviorTopology.cdcSource(TableLoader.fromHadoopTable(table.location()), monitor),
        CdcBronzeTableFixture.rowType(source),
        source,
        "cdc-" + source);
  }

  /** 조건이 맞을 때까지 기다린다. 제한 시간이 지나면 그대로 돌아간다(검증은 호출한 쪽이 한다). */
  private static void await(BooleanSupplier condition) throws Exception {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (System.nanoTime() < deadline && !condition.getAsBoolean()) {
      Thread.sleep(300);
    }
  }

  private static boolean tableEquals(Path directory, List<List<Object>> expected) {
    try {
      return CategoryExpectations.nonZero(CategoryExpectations.read(directory)).equals(expected);
    } catch (Exception e) {
      // 커밋 도중의 테이블을 읽으면 실패할 수 있다. 다음 확인에서 다시 읽는다.
      return false;
    }
  }

  /**
   * 스냅숏 하나의 이벤트. 상품 7개가 되풀이되고 도착 시각은 스냅숏마다 1분씩 늦다. 발생 시각은 도착 전 2분 안이다.
   *
   * <p>모든 시각이 정오 전후 몇 분 안이라 워터마크(도착 − 1분)가 보정 기간(10분)을 넘기지 않는다. 판이 언제 닿아도 고쳐진다.
   */
  private static List<BehaviorEvent> events(int number) {
    Instant arrival = NOON.plus(Duration.ofMinutes(number));
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < PER_SNAPSHOT; i++) {
      Instant occurredAt = arrival.minusSeconds(1 + i % 120);
      String productId = "p" + (i % 7);
      events.add(
          arrivedAt(
              i % 2 == 0
                  ? view(productId, "s" + i % 20, occurredAt)
                  : addToCart(productId, 1 + i % 3, "s" + i % 20, occurredAt),
              arrival));
    }
    return events;
  }

  private static List<ProductChange> firstProducts() {
    List<ProductChange> changes = new ArrayList<>();
    for (int p = 0; p < 6; p++) {
      changes.add(product("p" + p, "C" + p % 3, 100L * (p + 1), NOON.minusSeconds(300), 10 + p));
    }
    // p0은 정오 30초 전에 카테고리가 바뀌고, p1은 지워진다(마지막 판이 남는다). p6은 판이 없다.
    changes.add(product("p0", "X", 900, NOON.minusSeconds(30), 20));
    changes.add(productDeleted("p1", "C1", 200, NOON.minusSeconds(20), 21));
    return changes;
  }

  /** 도는 중에 닿는 상품 변경: 이미 집계한 이벤트의 카테고리를 바꾼다. */
  private static List<ProductChange> laterProducts() {
    return List.of(
        product("p2", "Y", 50, NOON.plusSeconds(60), 30),
        product("p6", "Z", 70, NOON.minusSeconds(180), 31));
  }

  private static List<OrderChange> orders() {
    List<OrderChange> changes = new ArrayList<>();
    long lsn = 100;
    for (int o = 0; o < 30; o++) {
      Instant ordered = NOON.minusSeconds(60).plusSeconds(4L * o);
      String productId = "p" + (o % 7);
      changes.add(order("o" + o, productId, 1000L + o, "CREATED", ordered, lsn++));
      if (o % 5 == 1) {
        changes.add(order("o" + o, productId, 1000L + o, "CANCELLED", ordered, lsn++));
      } else if (o % 5 == 2) {
        changes.add(orderDeleted("o" + o, productId, 1000L + o, ordered, lsn++));
      }
    }
    return changes;
  }

  /** 끝난 뒤의 카테고리 테이블(0뿐인 행 제외). 앞 두 스냅숏을 읽는 중에 실패를 넣을 수 있다. */
  private List<List<Object>> runGold(Path directory, boolean injectFailure) throws Exception {
    CollectingRowSink.clear();
    FailOnce.reset(injectFailure);
    Inputs inputs = createInputs(directory);
    List<BehaviorEvent> firstTwo = new ArrayList<>(events(0));
    firstTwo.addAll(events(1));
    appendEvents(inputs.silver(), events(0));
    appendEvents(inputs.silver(), events(1));
    appendProducts(inputs.products(), firstProducts());
    appendOrders(inputs.orders(), orders());
    Duration window = GoldBehaviorTopologyTest.LIMITS.window();
    List<List<Object>> before =
        CategoryExpectations.expected(firstTwo, firstProducts(), orders(), window);
    List<BehaviorEvent> all = new ArrayList<>(firstTwo);
    all.addAll(events(2));
    List<ProductChange> allProducts = new ArrayList<>(firstProducts());
    allProducts.addAll(laterProducts());
    List<List<Object>> after = CategoryExpectations.expected(all, allProducts, orders(), window);

    JobClient job = start(inputs, directory, 2);
    try {
      await(() -> tableEquals(directory, before));
      // 다시 시작한 뒤에도 새 스냅숏을 이어 읽어 앞에서 낸 행을 고치는지 본다.
      appendProducts(inputs.products(), laterProducts());
      appendEvents(inputs.silver(), events(2));
      await(() -> tableEquals(directory, after));
    } finally {
      job.cancel().get();
    }
    assertThat(after).isNotEqualTo(before);
    return CategoryExpectations.nonZero(CategoryExpectations.read(directory));
  }

  @Test
  @DisplayName("[ENRICHOPS-R3] 체크포인트 뒤 실패로 다시 시작해도 카테고리 테이블의 최종 값이 실패 없는 실행과 같고 직접 계산한 값과 같다")
  void restartFromCheckpointProducesTheSameFinalValues() throws Exception {
    List<List<Object>> withoutFailure = runGold(warehouse.resolve("steady"), false);
    assertThat(FailOnce.FAILURES).hasValue(0);
    List<List<Object>> withFailure = runGold(warehouse.resolve("restarted"), true);

    assertThat(FailOnce.FAILURES).hasValue(1);
    List<BehaviorEvent> all = new ArrayList<>(events(0));
    all.addAll(events(1));
    all.addAll(events(2));
    List<ProductChange> allProducts = new ArrayList<>(firstProducts());
    allProducts.addAll(laterProducts());
    List<List<Object>> expected =
        CategoryExpectations.expected(
            all, allProducts, orders(), GoldBehaviorTopologyTest.LIMITS.window());
    assertThat(withoutFailure).isEqualTo(expected);
    assertThat(withFailure).isEqualTo(expected);
    // ClickHouse로 간 행도 키마다 emitted_at이 가장 큰 행이 같은 값이다.
    assertThat(CategoryExpectations.nonZero(CategoryExpectations.latestReceived()))
        .isEqualTo(expected);
  }

  private static long lateVersions(JobID job) {
    return REPORTER.findOperatorMetricGroups(job, "categories-join").stream()
        .map(group -> REPORTER.getMetricsByGroup(group).get("late_versions"))
        .mapToLong(metric -> metric == null ? 0 : ((Counter) metric).getCount())
        .sum();
  }

  @Test
  @DisplayName(
      "[ENRICH-R7] [ENRICH-R9] CDC 입력은 언제나 유휴라 결합의 워터마크가 이벤트만으로 나아가고, 보정 기간을 넘긴 판은 late_versions로 한 번 센다")
  void theJoinWatermarkFollowsEventsOnly() throws Exception {
    CollectingRowSink.clear();
    FailOnce.reset(false);
    Path directory = warehouse.resolve("late");
    Inputs inputs = createInputs(directory);
    // 30분 뒤에 도착한 이벤트: 워터마크는 정오 + 29분까지 나아간다. CDC 테이블은 비어 있다.
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      events.add(arrivedAt(view("p1", "s1", NOON.plusSeconds(1_680 + i)), NOON.plusSeconds(1_800)));
    }
    appendEvents(inputs.silver(), events);

    // silver의 split이 하나라 병렬도 1로 둔다. split이 없는 silver 작업은 워터마크를 내지 않는다(이 테스트가 보는 것이 아니다).
    JobClient job = start(inputs, directory, 1);
    try {
      await(() -> !CollectingRowSink.received(GoldBehaviorTopologyTest.categoryTable()).isEmpty());
      // 정오에 시작한 판: 정오 + 보정 10분 + 순서 어긋남 1분이 워터마크보다 앞서 늦은 판이다.
      appendProducts(inputs.products(), List.of(product("p1", "A", 100, NOON, 1)));
      await(() -> lateVersions(job.getJobID()) > 0);
      Thread.sleep(1_000);
    } finally {
      job.cancel().get();
    }

    assertThat(lateVersions(job.getJobID())).isEqualTo(1);
  }
}
