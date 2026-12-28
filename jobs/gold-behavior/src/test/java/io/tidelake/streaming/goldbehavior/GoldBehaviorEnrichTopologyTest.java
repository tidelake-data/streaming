package io.tidelake.streaming.goldbehavior;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.addToCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.removeFromCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.order;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.orderDeleted;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.product;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.productDeleted;
import static io.tidelake.streaming.goldbehavior.GoldTableFixture.row;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.OrderChange;
import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.ProductChange;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** 이벤트, 상품 변경, 주문 변경을 가짜 source로 넣고 gold.category_activity_1m을 미니 클러스터에서 만든다. */
@Tag("integration")
class GoldBehaviorEnrichTopologyTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  @TempDir Path warehouse;

  /** 첫 행을 내기 전에 쉰다. 상품 변경이 이벤트보다 늦게 결합에 닿게 한다. */
  private static final class Delayed implements MapFunction<RowData, RowData> {
    private static final long serialVersionUID = 1L;
    private static final long DELAY_MS = 1_500;
    private boolean waited;

    @Override
    public RowData map(RowData row) throws Exception {
      if (!waited) {
        Thread.sleep(DELAY_MS);
        waited = true;
      }
      return row;
    }
  }

  private static Instant at(int minutes, int seconds) {
    return NOON.plusSeconds(60L * minutes + seconds);
  }

  private static long windowOf(int minutes) {
    return at(minutes, 0).toEpochMilli();
  }

  /** 끝까지 돌린 뒤 카테고리 테이블의 행. delayProducts면 상품 변경이 이벤트보다 늦게 닿는다. */
  private static List<List<Object>> run(
      Path directory,
      List<BehaviorEvent> events,
      List<ProductChange> products,
      List<OrderChange> orders,
      boolean delayProducts)
      throws Exception {
    CollectingRowSink.clear();
    GoldBehaviorTopology.Targets targets = GoldTableFixture.create(directory);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(2);
    RowType silverType = SilverTableFixture.rowType();
    GoldBehaviorTopology.Cdc cdc = CdcBronzeTableFixture.streams(env, products, orders);
    if (delayProducts) {
      cdc =
          new GoldBehaviorTopology.Cdc(
              cdc.products()
                  .map(new Delayed(), InternalTypeInfo.of(cdc.productsType()))
                  .setParallelism(1),
              cdc.productsType(),
              cdc.orders(),
              cdc.ordersType());
    }
    GoldBehaviorTopology.build(
        env.fromData(
            events.stream().map(SilverTableFixture::row).toList(), InternalTypeInfo.of(silverType)),
        silverType,
        cdc,
        GoldBehaviorTopologyTest.SETTINGS,
        targets);
    env.execute("gold-behavior-enrich-test");
    return CategoryExpectations.read(directory);
  }

  @Test
  @DisplayName(
      "[ENRICH-R1] [ENRICH-R2] [ENRICH-R3] [ENRICH-R4] [ENRICH-R5] [ENRICHOPS-R4] gold-behavior 잡이 이벤트와 주문에 그 시각의 상품 정보를 붙여 손으로 계산한 카테고리 행을 만든다")
  void loadsTheCategoryTableWithHandComputedValues() throws Exception {
    List<ProductChange> products =
        List.of(
            product("p1", "A", 1000, at(0, 0), 5),
            product("p1", "A", 2000, at(5, 0), 9),
            product("p2", "B", 500, at(0, 0), 6),
            // 삭제 뒤에도 마지막 판(B)이 쓰인다.
            productDeleted("p2", "B", 500, at(2, 0), 7));
    List<BehaviorEvent> events =
        List.of(
            addToCart("p1", 2, "s1", at(4, 0)),
            addToCart("p1", 2, "s1", at(6, 0)),
            removeFromCart("p1", 1, "s1", at(6, 10)),
            view("p2", "s2", at(3, 0)),
            // 판이 없는 상품, 판이 시작되기 전의 시각은 UNKNOWN이다.
            click("p3", "s3", at(3, 5)),
            view("p1", "s1", at(-1, 0)),
            view(null, "s4", at(3, 0)));
    List<OrderChange> orders =
        List.of(
            order("o1", "p1", 30000, "CREATED", at(4, 30), 20),
            order("o2", "p2", 5000, "CREATED", at(3, 0), 21),
            order("o2", "p2", 5000, "CANCELLED", at(3, 0), 22),
            order("o3", "p1", 7000, "CREATED", at(6, 0), 23),
            orderDeleted("o3", "p1", 7000, at(6, 0), 24),
            order("o4", "p3", 1000, "PAID", at(3, 20), 25));

    List<List<Object>> table = run(warehouse, events, products, orders, false);

    assertThat(CategoryExpectations.nonZero(table))
        .containsExactlyInAnyOrder(
            row(windowOf(4), "A", 0L, 0L, 1L, 2000L, 1L, 1L, 30000L),
            row(windowOf(6), "A", 0L, 0L, 1L, 4000L, 2L, 0L, 0L),
            row(windowOf(3), "B", 1L, 0L, 0L, 0L, 1L, 0L, 0L),
            row(windowOf(3), "UNKNOWN", 0L, 1L, 0L, 0L, 1L, 1L, 1000L),
            row(windowOf(-1), "UNKNOWN", 1L, 0L, 0L, 0L, 1L, 0L, 0L));
    assertThat(CategoryExpectations.nonZero(table))
        .isEqualTo(
            CategoryExpectations.expected(
                events, products, orders, GoldBehaviorTopologyTest.LIMITS.window()));
    // 기존 세 테이블도 그대로 만들어진다.
    assertThat(GoldTableFixture.read(warehouse).get(GoldSchema.PRODUCT_ACTIVITY)).hasSize(5);
  }

  /** 상품 5개의 카테고리·가격이 5분 동안 바뀌고, 이벤트 300건과 주문 60건(취소·삭제·다시 온 옛 레코드 포함)이 섞인다. */
  private record Mixed(
      List<BehaviorEvent> events, List<ProductChange> products, List<OrderChange> orders) {}

  private static Mixed mixed() {
    Random random = new Random(14);
    List<ProductChange> products = new ArrayList<>();
    long lsn = 1;
    for (int p = 0; p < 5; p++) {
      for (int change = 0; change < 4; change++) {
        products.add(
            product(
                "p" + p,
                "C" + random.nextInt(3),
                100L * (1 + random.nextInt(9)),
                at(change * 90 / 60, (change * 90) % 60 + p),
                lsn++));
      }
    }
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      String productId = "p" + random.nextInt(6);
      Instant occurred = at(0, random.nextInt(360));
      events.add(
          switch (i % 3) {
            case 0 -> view(productId, "s" + i % 7, occurred);
            case 1 -> click(productId, "s" + i % 7, occurred);
            default -> addToCart(productId, 1 + random.nextInt(3), "s" + i % 7, occurred);
          });
    }
    List<OrderChange> orders = new ArrayList<>();
    for (int o = 0; o < 40; o++) {
      Instant ordered = at(0, random.nextInt(360));
      String productId = "p" + random.nextInt(6);
      orders.add(order("o" + o, productId, 1000L + o, "CREATED", ordered, lsn++));
      if (o % 4 == 1) {
        orders.add(order("o" + o, productId, 1000L + o, "CANCELLED", ordered, lsn++));
      } else if (o % 4 == 2) {
        orders.add(orderDeleted("o" + o, productId, 1000L + o, ordered, lsn++));
      }
    }
    return new Mixed(events, products, orders);
  }

  @Test
  @DisplayName("[ENRICH-R6] 상품 변경이 이벤트보다 먼저 와도, 늦게 와도, 입력이 섞여도 최종 행이 같고 직접 계산한 값과 같다")
  void resultDoesNotDependOnArrivalOrder() throws Exception {
    Mixed data = mixed();
    List<BehaviorEvent> shuffledEvents = new ArrayList<>(data.events());
    Collections.shuffle(shuffledEvents, new Random(1));
    List<ProductChange> reversedProducts = new ArrayList<>(data.products());
    Collections.reverse(reversedProducts);
    List<OrderChange> reversedOrders = new ArrayList<>(data.orders());
    Collections.reverse(reversedOrders);

    List<List<Object>> productsFirst =
        run(warehouse.resolve("first"), data.events(), data.products(), data.orders(), false);
    List<List<Object>> productsLate =
        run(warehouse.resolve("late"), shuffledEvents, reversedProducts, reversedOrders, true);

    List<List<Object>> expected =
        CategoryExpectations.expected(
            data.events(),
            data.products(),
            data.orders(),
            GoldBehaviorTopologyTest.LIMITS.window());
    assertThat(expected).hasSizeGreaterThan(10);
    assertThat(CategoryExpectations.nonZero(productsFirst)).isEqualTo(expected);
    assertThat(CategoryExpectations.nonZero(productsLate)).isEqualTo(expected);
  }

  @Test
  @DisplayName(
      "[ENRICHOPS-R1] 상품 변경이 늦게 와 건수가 줄어든 행을 다시 보내면 ClickHouse 사본은 emitted_at이 큰 줄어든 행을 남겨 Iceberg와 같다")
  void aDecreasedRowWinsOnClickHouseByEmittedAt() throws Exception {
    List<ProductChange> products = List.of(product("p1", "A", 1000, at(0, 0), 5));
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      events.add(view("p1", "s1", at(1, i)));
    }

    List<List<Object>> table = run(warehouse, events, products, List.of(), true);

    List<Object> unknownBefore = row(windowOf(1), "UNKNOWN", 20L, 0L, 0L, 0L, 20L, 0L, 0L);
    // 판이 닿기 전에 UNKNOWN 행이 건수 20으로 나갔다가 0으로 줄었다.
    assertThat(CollectingRowSink.received(GoldSchema.CATEGORY_ACTIVITY))
        .anySatisfy(received -> assertThat(received.subList(0, 9)).isEqualTo(unknownBefore));
    assertThat(table)
        .containsExactlyInAnyOrder(
            row(windowOf(1), "A", 20L, 0L, 0L, 0L, 20L, 0L, 0L),
            row(windowOf(1), "UNKNOWN", 0L, 0L, 0L, 0L, 0L, 0L, 0L));
    assertThat(CategoryExpectations.latestReceived()).isEqualTo(table);
  }
}
