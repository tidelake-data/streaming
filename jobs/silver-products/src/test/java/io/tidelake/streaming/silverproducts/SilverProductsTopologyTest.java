package io.tidelake.streaming.silverproducts;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.InMemorySchemas;
import io.tidelake.streaming.silverproducts.function.DecodeFunction;
import io.tidelake.streaming.silverproducts.rule.ProductSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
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
class SilverProductsTopologyTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  private static final int PRODUCTS = 120;

  @TempDir Path warehouse;

  private final Schema tableSchema = ProductSchema.tableSchema(ContractSchemas.productChange());
  private final RowType rowType = FlinkSchemaUtil.convert(tableSchema);

  /** 체크포인트가 한 번 끝나고 정해진 건수를 넘긴 뒤 한 번만 실패한다. 다시 시작한 뒤에는 통과시킨다. */
  private static final class FailOnce implements MapFunction<byte[], byte[]>, CheckpointListener {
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
    public byte[] map(byte[] value) throws Exception {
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

  private Table createTable(Path directory) throws Exception {
    try (HadoopCatalog catalog =
        new HadoopCatalog(
            new org.apache.hadoop.conf.Configuration(), directory.toUri().toString())) {
      IcebergTables.ensure(
          catalog, SilverProductsTopology.TABLE, tableSchema, ProductSchema.partitionSpec());
      return catalog.loadTable(SilverProductsTopology.TABLE);
    }
  }

  /** 변경들을 토픽에서 온 순서대로 넣고 끝까지 돌린 뒤의 테이블: product_id → 가격. */
  private Map<String, Long> run(Path directory, List<GenericRecord> changes, boolean injectFailure)
      throws Exception {
    FailOnce.reset(injectFailure);
    Table table = createTable(directory);
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
    configuration.set(
        RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(200));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(2);
    env.enableCheckpointing(200);
    DataStream<byte[]> values =
        env.fromData(
                changes.stream().map(Changes::wire).toList(),
                PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO)
            .setParallelism(1)
            .map(new FailOnce(), PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO)
            .setParallelism(1);
    SilverProductsTopology.build(
        values,
        new DecodeFunction(InMemorySchemas.factory(), ContractSchemas.productChange(), rowType),
        rowType,
        TableLoader.fromHadoopTable(table.location()));
    env.execute("silver-products-test");

    table.refresh();
    Map<String, Long> prices = new TreeMap<>();
    int rows = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      for (Record record : records) {
        rows++;
        prices.put(record.getField("product_id").toString(), (Long) record.getField("price"));
        assertThat(record.getField("updated_at"))
            .isEqualTo(OffsetDateTime.parse(Changes.UPDATED_AT));
      }
    }
    // 키마다 한 행이다. 같은 키의 행이 둘이면 여기서 드러난다.
    assertThat(rows).isEqualTo(prices.size());
    return prices;
  }

  private static String id(int number) {
    return String.format("product-%06d", number);
  }

  /**
   * 상품마다 삽입, 수정 둘을 넣고 셋 중 하나는 지운다. 위치는 뒤로 갈수록 크다.
   *
   * @return 변경 목록. 끝난 뒤 남아야 하는 것은 3으로 나눠 떨어지지 않는 번호의 상품이고 가격은 번호 + 2다
   */
  private static List<GenericRecord> history() {
    List<GenericRecord> changes = new ArrayList<>();
    long lsn = 1000;
    for (int round = 0; round < 3; round++) {
      for (int number = 0; number < PRODUCTS; number++) {
        changes.add(Changes.change(id(number), round == 0 ? "c" : "u", lsn++, number + round));
      }
    }
    for (int number = 0; number < PRODUCTS; number += 3) {
      changes.add(Changes.change(id(number), "d", lsn++, number + 2));
    }
    return changes;
  }

  private static Map<String, Long> expected() {
    Map<String, Long> prices = new TreeMap<>();
    for (int number = 0; number < PRODUCTS; number++) {
      if (number % 3 != 0) {
        prices.put(id(number), number + 2L);
      }
    }
    return prices;
  }

  @Test
  @DisplayName("[CDC-R7] 삽입·수정·삭제가 섞여 오면 상품마다 마지막 값만 남고 삭제된 상품은 없다")
  void keepsTheLastValuePerProductAndRemovesDeleted() throws Exception {
    assertThat(run(warehouse, history(), false)).isEqualTo(expected());
  }

  @Test
  @DisplayName("[CDC-R7] 같은 상품의 변경이 위치의 역순으로 와도 위치가 큰 쪽의 값이 남는다")
  void laterPositionWinsWhenChangesArriveReversed() throws Exception {
    List<GenericRecord> reversed =
        List.of(
            Changes.change("p1", "u", 30L, 300L),
            Changes.change("p1", "c", 10L, 100L),
            Changes.change("p2", "d", 40L, 1L),
            Changes.change("p2", "c", 20L, 200L),
            Changes.change("p3", "r", null, 5L));

    assertThat(run(warehouse, reversed, false)).isEqualTo(Map.of("p1", 300L, "p3", 5L));
  }

  @Test
  @DisplayName("[CDC-R7] 체크포인트 뒤 실패로 다시 시작해도 결과가 실패 없는 실행과 같다")
  void restartFromCheckpointGivesTheSameTable() throws Exception {
    Map<String, Long> steady = run(warehouse.resolve("steady"), history(), false);
    assertThat(FailOnce.FAILURES).hasValue(0);

    Map<String, Long> restarted = run(warehouse.resolve("restarted"), history(), true);

    assertThat(FailOnce.FAILURES).hasValue(1);
    assertThat(steady).isEqualTo(expected());
    assertThat(restarted).isEqualTo(expected());
  }
}
