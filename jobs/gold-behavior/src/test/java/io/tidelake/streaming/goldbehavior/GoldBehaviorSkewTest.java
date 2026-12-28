package io.tidelake.streaming.goldbehavior;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** 상품 하나에 이벤트가 몰린 입력을 병렬도 4로 돌리고, 상품별 1차 집계의 병렬 작업마다 받은 건수를 Flink의 지표로 읽는다. */
@Tag("integration")
class GoldBehaviorSkewTest {
  private static final InMemoryReporter REPORTER = InMemoryReporter.createWithRetainedMetrics();

  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .setConfiguration(REPORTER.addToConfiguration(new Configuration()))
              .build());

  private static final int PARALLELISM = 4;
  private static final int EVENTS = 10_000;

  @TempDir Path warehouse;

  @Test
  @DisplayName("[GOLD-R9] 상품 하나가 10,000건의 50%를 차지해도 상품별 1차 집계에서 가장 많이 받은 병렬 작업의 입력은 평균의 2배 이하다")
  void aHotProductDoesNotOverloadOneSubtask() throws Exception {
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < EVENTS; i++) {
      // 짝수 번째는 모두 한 상품이다. 나머지는 상품 199개에 나뉜다. 5분에 걸친다.
      String product = i % 2 == 0 ? "product-hot" : "product-" + (i % 199);
      events.add(view(product, "session-" + (i % 500), NOON.plusSeconds(i % 300)));
    }
    CollectingRowSink.clear();
    GoldBehaviorTopology.Targets targets = GoldTableFixture.create(warehouse);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(PARALLELISM);
    RowType silverType = SilverTableFixture.rowType();
    // 분산 번호의 수는 기본값과 같이 병렬도의 4배다.
    GoldBehaviorTopology.build(
        env.fromData(
            events.stream().map(SilverTableFixture::row).toList(), InternalTypeInfo.of(silverType)),
        silverType,
        CdcBronzeTableFixture.empty(env),
        new GoldBehaviorTopology.Settings(
            GoldBehaviorTopologyTest.LIMITS,
            Duration.ofMillis(20),
            Duration.ofMillis(50),
            4 * PARALLELISM,
            Duration.ofMinutes(10)),
        targets);

    JobID job = env.execute("gold-behavior-skew-test").getJobID();

    List<Long> inputs =
        REPORTER.findOperatorMetricGroups(job, "products-partial").stream()
            .map(group -> ((Counter) REPORTER.getMetricsByGroup(group).get("numRecordsIn")))
            .map(Counter::getCount)
            .toList();
    assertThat(inputs).hasSize(PARALLELISM);
    assertThat(inputs.stream().mapToLong(Long::longValue).sum()).isEqualTo(EVENTS);
    long average = EVENTS / PARALLELISM;
    assertThat(inputs).allSatisfy(input -> assertThat(input).isLessThanOrEqualTo(2 * average));
    // 나눠 모아도 값은 맞다: 몰린 상품의 이벤트 수 합이 5,000이다.
    assertThat(
            GoldTableFixture.read(warehouse).get(GoldSchema.PRODUCT_ACTIVITY).stream()
                .filter(row -> row.get(1).equals("product-hot"))
                .mapToLong(row -> (Long) row.get(8))
                .sum())
        .isEqualTo(EVENTS / 2);
  }

  @Test
  @DisplayName("[ENRICHOPS-R2] 상품 하나가 10,000건의 50%를 차지해도 결합 연산자에서 가장 많이 받은 병렬 작업의 입력은 평균의 2배 이하다")
  void aHotProductDoesNotOverloadOneJoinSubtask() throws Exception {
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < EVENTS; i++) {
      String product = i % 2 == 0 ? "product-hot" : "product-" + (i % 199);
      events.add(view(product, "session-" + (i % 500), NOON.plusSeconds(i % 300)));
    }
    List<CdcBronzeTableFixture.ProductChange> products = productVersions();
    CollectingRowSink.clear();
    GoldBehaviorTopology.Targets targets = GoldTableFixture.create(warehouse);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(PARALLELISM);
    RowType silverType = SilverTableFixture.rowType();
    int buckets = 4 * PARALLELISM;
    GoldBehaviorTopology.build(
        env.fromData(
            events.stream().map(SilverTableFixture::row).toList(), InternalTypeInfo.of(silverType)),
        silverType,
        CdcBronzeTableFixture.streams(env, products, List.of()),
        new GoldBehaviorTopology.Settings(
            GoldBehaviorTopologyTest.LIMITS,
            Duration.ofMillis(20),
            Duration.ofMillis(50),
            buckets,
            Duration.ofMinutes(10)),
        targets);

    JobID job = env.execute("gold-behavior-enrich-skew-test").getJobID();

    List<Long> inputs =
        REPORTER.findOperatorMetricGroups(job, "categories-join").stream()
            .map(group -> ((Counter) REPORTER.getMetricsByGroup(group).get("numRecordsIn")))
            .map(Counter::getCount)
            .toList();
    // 이벤트 전부와 분산 번호마다 복제된 판.
    long total = EVENTS + (long) products.size() * buckets;
    assertThat(inputs).hasSize(PARALLELISM);
    assertThat(inputs.stream().mapToLong(Long::longValue).sum()).isEqualTo(total);
    long average = total / PARALLELISM;
    assertThat(inputs).allSatisfy(input -> assertThat(input).isLessThanOrEqualTo(2 * average));
    // 나눠 붙여도 값은 맞다: 몰린 상품의 카테고리 HOT의 이벤트 수 합이 5,000이다.
    assertThat(
            CategoryExpectations.read(warehouse).stream()
                .filter(row -> row.get(1).equals("HOT"))
                .mapToLong(row -> (Long) row.get(6))
                .sum())
        .isEqualTo(EVENTS / 2);
  }

  /** 몰린 상품(카테고리 HOT)과 나머지 199개의 판 하나씩. */
  private static List<CdcBronzeTableFixture.ProductChange> productVersions() {
    List<CdcBronzeTableFixture.ProductChange> products = new ArrayList<>();
    products.add(
        CdcBronzeTableFixture.product("product-hot", "HOT", 100, NOON.minusSeconds(60), 1));
    for (int p = 0; p < 199; p++) {
      products.add(
          CdcBronzeTableFixture.product(
              "product-" + p, "C" + (p % 5), 100, NOON.minusSeconds(60), 2 + p));
    }
    return products;
  }
}
