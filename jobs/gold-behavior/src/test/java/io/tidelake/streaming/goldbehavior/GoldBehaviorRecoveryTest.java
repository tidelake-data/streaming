package io.tidelake.streaming.goldbehavior;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.addToCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.arrivedAt;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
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
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * 실제 Iceberg source로 silver 테이블을 이어 읽으면서, 체크포인트 뒤에 실패를 일으켜 다시 시작하게 한다.
 *
 * <p>silver를 읽은 위치와 집계 상태, gold의 커밋이 같은 체크포인트에 묶여 있는지를 본다.
 */
@Tag("integration")
class GoldBehaviorRecoveryTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  private static final int PER_SNAPSHOT = 200;
  private static final Duration TIMEOUT = Duration.ofSeconds(90);

  @TempDir Path warehouse;

  private final Schema silverSchema = SilverTableFixture.schema();
  private final RowType silverType = SilverTableFixture.rowType();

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
    public RowData map(RowData row) throws Exception {
      seen++;
      // 체크포인트가 읽는 도중에 끝나도록 천천히 흘린다.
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

  private Table createSilver(Path directory) throws Exception {
    try (HadoopCatalog catalog =
        new HadoopCatalog(
            new org.apache.hadoop.conf.Configuration(), directory.toUri().toString())) {
      IcebergTables.ensure(
          catalog,
          GoldBehaviorTopology.SILVER_TABLE,
          silverSchema,
          PartitionSpec.builderFor(silverSchema).day("occurred_at").build());
      return catalog.loadTable(GoldBehaviorTopology.SILVER_TABLE);
    }
  }

  /** silver 잡이 한 번 커밋한 것처럼 이벤트들을 스냅숏 하나로 쌓는다. */
  private void appendSnapshot(Table silver, List<BehaviorEvent> events) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    FlinkSink.forRowData(
            env.fromData(
                events.stream().map(SilverTableFixture::row).toList(),
                InternalTypeInfo.of(silverType)))
        .tableLoader(TableLoader.fromHadoopTable(silver.location()))
        .writeParallelism(1)
        .append();
    env.execute("append-silver-snapshot");
  }

  /**
   * 스냅숏 하나의 이벤트 PER_SNAPSHOT건. 상품 7개와 세션 20개가 스냅숏마다 되풀이되어, 뒤 스냅숏이 앞 스냅숏의 키를 고친다.
   *
   * @param number 0부터. 도착 시각은 스냅숏마다 1분씩 늦고, 발생 시각은 도착 전 2분 안에 흩어진다
   */
  private static List<BehaviorEvent> snapshot(int number) {
    Instant arrival = NOON.plus(Duration.ofMinutes(number));
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < PER_SNAPSHOT; i++) {
      Instant occurredAt = arrival.minusSeconds(1 + i % 120);
      String product = "p" + (i % 7);
      String session = "s" + (i % 20);
      events.add(
          arrivedAt(
              switch (i % 3) {
                case 0 -> view(product, session, occurredAt);
                case 1 -> click(product, session, occurredAt);
                default -> addToCart(product, 1 + i % 4, session, occurredAt);
              },
              arrival));
    }
    return events;
  }

  /** gold 세 테이블이 기대와 같아질 때까지 기다린다. 제한 시간이 지나면 그대로 돌아간다(검증은 호출한 쪽이 한다). */
  private static void await(Path directory, Map<String, List<List<Object>>> expected)
      throws Exception {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      if (GoldTableFixture.read(directory).equals(expected)) {
        return;
      }
      Thread.sleep(300);
    }
  }

  /** 스냅숏 둘이 쌓인 silver를 읽기 시작하고, 도는 중에 셋째 스냅숏을 쌓는다. 끝난 뒤의 gold 세 테이블. */
  private Map<String, List<List<Object>>> runGold(
      Path directory, List<List<BehaviorEvent>> snapshots, boolean injectFailure) throws Exception {
    CollectingRowSink.clear();
    FailOnce.reset(injectFailure);
    Table silver = createSilver(directory);
    appendSnapshot(silver, snapshots.get(0));
    appendSnapshot(silver, snapshots.get(1));
    GoldBehaviorTopology.Targets targets = GoldTableFixture.create(directory);
    Duration window = GoldBehaviorTopologyTest.LIMITS.window();
    List<BehaviorEvent> firstTwo = new ArrayList<>(snapshots.get(0));
    firstTwo.addAll(snapshots.get(1));
    List<BehaviorEvent> all = new ArrayList<>(firstTwo);
    all.addAll(snapshots.get(2));

    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
    configuration.set(
        RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(2);
    env.enableCheckpointing(200);
    DataStream<RowData> silverRows =
        GoldBehaviorTopology.read(
                env,
                GoldBehaviorTopology.source(
                    TableLoader.fromHadoopTable(silver.location()), Duration.ofMillis(300)),
                silverType)
            .map(new FailOnce(), InternalTypeInfo.of(silverType))
            .setParallelism(1);
    GoldBehaviorTopology.build(
        silverRows,
        silverType,
        CdcBronzeTableFixture.empty(env),
        GoldBehaviorTopologyTest.SETTINGS,
        targets);
    JobClient job = env.executeAsync("gold-behavior-recovery-test");
    try {
      await(directory, GoldTableFixture.expected(firstTwo, window));
      // 다시 시작한 뒤에도 새 스냅숏을 이어 읽어 앞에서 낸 키의 값을 고치는지 본다.
      appendSnapshot(silver, snapshots.get(2));
      await(directory, GoldTableFixture.expected(all, window));
    } finally {
      job.cancel().get();
    }
    return GoldTableFixture.read(directory);
  }

  @Test
  @DisplayName("[GOLD-R10] 체크포인트 뒤 실패로 다시 시작해도 세 테이블의 최종 값이 실패 없는 실행과 같고, 이벤트에서 직접 계산한 값과 같다")
  void restartFromCheckpointProducesTheSameFinalValues() throws Exception {
    // 두 실행이 같은 이벤트를 읽게 한 번만 만든다(event_id가 분산 번호를 정한다).
    List<List<BehaviorEvent>> snapshots = List.of(snapshot(0), snapshot(1), snapshot(2));
    List<BehaviorEvent> all = snapshots.stream().flatMap(List::stream).toList();

    Map<String, List<List<Object>>> withoutFailure =
        runGold(warehouse.resolve("steady"), snapshots, false);
    assertThat(FailOnce.FAILURES).hasValue(0);
    Map<String, List<List<Object>>> withFailure =
        runGold(warehouse.resolve("restarted"), snapshots, true);

    assertThat(FailOnce.FAILURES).hasValue(1);
    Map<String, List<List<Object>>> expected =
        GoldTableFixture.expected(all, GoldBehaviorTopologyTest.LIMITS.window());
    assertThat(withoutFailure).isEqualTo(expected);
    assertThat(withFailure).isEqualTo(expected);
    // ClickHouse로 간 행도 키마다 가장 많이 반영한 행이 같은 값이다(다시 시작해 같은 행이 다시 가도).
    assertThat(GoldTableFixture.latestReceived()).isEqualTo(expected);
  }
}
