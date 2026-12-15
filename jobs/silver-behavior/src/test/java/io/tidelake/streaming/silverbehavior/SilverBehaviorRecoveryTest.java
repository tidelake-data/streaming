package io.tidelake.streaming.silverbehavior;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.CollectingDlqSink;
import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ContractFixtures;
import io.tidelake.streaming.silverbehavior.rule.SilverSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.generic.GenericRecord;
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
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * 실제 Iceberg source로 bronze 테이블을 이어 읽으면서, 체크포인트 뒤에 실패를 일으켜 다시 시작하게 한다.
 *
 * <p>bronze를 읽은 위치와 중복 판정 상태, silver의 커밋이 같은 체크포인트에 묶여 있는지를 본다.
 */
@Tag("integration")
class SilverBehaviorRecoveryTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  private static final Instant NOON = Instant.parse("2026-12-15T12:00:00Z");
  private static final int PER_SNAPSHOT = 200;
  private static final int REPEATED = 20;
  private static final Duration TIMEOUT = Duration.ofSeconds(90);

  @TempDir Path warehouse;

  private final Schema bronzeSchema = BronzeTableFixture.schema();
  private final Schema silverSchema = SilverSchema.tableSchema(ContractFixtures.schema());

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

  private Table createBronze(Path directory) throws Exception {
    TableIdentifier id = SilverBehaviorTopology.BRONZE_TABLE;
    try (HadoopCatalog catalog =
        new HadoopCatalog(
            new org.apache.hadoop.conf.Configuration(), directory.toUri().toString())) {
      IcebergTables.ensure(
          catalog,
          id,
          bronzeSchema,
          PartitionSpec.builderFor(bronzeSchema).day("occurred_at").build());
      return catalog.loadTable(id);
    }
  }

  /** bronze 잡이 한 번 커밋한 것처럼 행들을 스냅숏 하나로 쌓는다. */
  private void appendSnapshot(Table bronze, List<RowData> rows) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    FlinkSink.forRowData(env.fromData(rows, InternalTypeInfo.of(BronzeTableFixture.rowType())))
        .tableLoader(TableLoader.fromHadoopTable(bronze.location()))
        .writeParallelism(1)
        .append();
    env.execute("append-bronze-snapshot");
  }

  /**
   * 스냅숏 하나의 행들. 새 이벤트 PER_SNAPSHOT건에, 앞 스냅숏의 이벤트 REPEATED건을 다시 넣는다(스냅숏을 넘는 중복).
   *
   * @param number 0부터. 도착 시각은 스냅숏마다 1분씩 늦다
   */
  private static List<RowData> snapshot(int number) {
    Instant arrivedAt = NOON.plus(Duration.ofMinutes(number));
    List<RowData> rows = new ArrayList<>();
    long offset = 1000L * number;
    for (int i = 0; i < PER_SNAPSHOT; i++) {
      rows.add(BronzeTableFixture.row(event(number, i), 0, offset++, arrivedAt));
    }
    for (int i = 0; number > 0 && i < REPEATED; i++) {
      rows.add(BronzeTableFixture.row(event(number - 1, i), 0, offset++, arrivedAt));
    }
    return rows;
  }

  private static GenericRecord event(int snapshot, int index) {
    return SilverBehaviorTopologyTest.view(
        SilverBehaviorTopologyTest.id(snapshot * 1000 + index),
        NOON.plus(Duration.ofMinutes(snapshot)).minusSeconds(30));
  }

  private static void awaitRows(Table silver, int expected) throws Exception {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      silver.refresh();
      if (SilverBehaviorTopologyTest.ids(silver).size() >= expected) {
        return;
      }
      Thread.sleep(300);
    }
  }

  /** 스냅숏 둘이 쌓인 bronze를 읽기 시작하고, 도는 중에 셋째 스냅숏을 쌓는다. 끝난 뒤의 silver의 event_id. */
  private List<Object> runSilver(Path directory, boolean injectFailure) throws Exception {
    CollectingDlqSink.clear();
    FailOnce.reset(injectFailure);
    Table bronze = createBronze(directory);
    Table silver = SilverBehaviorTopologyTest.createSilver(directory, silverSchema);
    appendSnapshot(bronze, snapshot(0));
    appendSnapshot(bronze, snapshot(1));

    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
    configuration.set(
        RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(2);
    env.enableCheckpointing(200);
    DataStream<RowData> bronzeRows =
        SilverBehaviorTopology.read(
                env,
                SilverBehaviorTopology.source(
                    TableLoader.fromHadoopTable(bronze.location()), Duration.ofMillis(300)),
                BronzeTableFixture.rowType())
            .map(new FailOnce(), InternalTypeInfo.of(BronzeTableFixture.rowType()))
            .setParallelism(1);
    SilverBehaviorTopology.build(
        bronzeRows,
        BronzeTableFixture.rowType(),
        FlinkSchemaUtil.convert(silverSchema),
        SilverBehaviorTopologyTest.SETTINGS,
        TableLoader.fromHadoopTable(silver.location()),
        new CollectingDlqSink());
    JobClient job = env.executeAsync("silver-behavior-recovery-test");
    try {
      awaitRows(silver, 2 * PER_SNAPSHOT);
      // 다시 시작한 뒤에도 새 스냅숏을 이어 읽는지 본다.
      appendSnapshot(bronze, snapshot(2));
      awaitRows(silver, 3 * PER_SNAPSHOT);
    } finally {
      job.cancel().get();
    }
    silver.refresh();
    return SilverBehaviorTopologyTest.ids(silver);
  }

  @Test
  @DisplayName("[SILVER-R7] 체크포인트 뒤 실패로 다시 시작해도 silver에 빠지거나 겹친 event_id가 없고, 실패 없는 실행과 같다")
  void restartFromCheckpointNeitherLosesNorRepeatsEvents() throws Exception {
    List<Object> withoutFailure = runSilver(warehouse.resolve("steady"), false);
    assertThat(FailOnce.FAILURES).hasValue(0);

    List<Object> withFailure = runSilver(warehouse.resolve("restarted"), true);

    assertThat(FailOnce.FAILURES).hasValue(1);
    List<Object> expected = new ArrayList<>();
    for (int snapshot = 0; snapshot < 3; snapshot++) {
      for (int i = 0; i < PER_SNAPSHOT; i++) {
        expected.add(SilverBehaviorTopologyTest.id(snapshot * 1000 + i));
      }
    }
    assertThat(withoutFailure)
        .doesNotHaveDuplicates()
        .containsExactlyInAnyOrderElementsOf(expected);
    assertThat(withFailure).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(expected);
  }
}
