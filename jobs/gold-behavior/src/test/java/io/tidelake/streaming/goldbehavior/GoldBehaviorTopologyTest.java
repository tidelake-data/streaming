package io.tidelake.streaming.goldbehavior;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.addToCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.event;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.onPlatform;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.removeFromCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static io.tidelake.streaming.goldbehavior.GoldTableFixture.row;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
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

/** silver의 행을 가짜 source로 넣고, 로컬 파일의 Iceberg 테이블과 가짜 ClickHouse sink로 토폴로지 전체를 미니 클러스터에서 돌린다. */
@Tag("integration")
class GoldBehaviorTopologyTest {
  @RegisterExtension
  static final MiniClusterExtension FLINK =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(4)
              .build());

  static final Limits LIMITS =
      new Limits(
          Duration.ofMinutes(1),
          Duration.ofHours(1),
          Duration.ofMinutes(90),
          Duration.ofDays(1),
          Duration.ofMinutes(1));
  // 주기를 짧게 둬서 실행 도중에도 값이 나가게 한다.
  static final GoldBehaviorTopology.Settings SETTINGS =
      new GoldBehaviorTopology.Settings(
          LIMITS, Duration.ofMillis(20), Duration.ofMillis(50), 8, Duration.ofMinutes(10));

  @TempDir Path warehouse;

  static String categoryTable() {
    return GoldSchema.CATEGORY_ACTIVITY;
  }

  /** 한 건마다 잠깐 쉰다. 실행이 내보내기 주기보다 길어져 같은 키의 값이 여러 번 나간다. */
  private static final class Slow implements MapFunction<RowData, RowData> {
    private static final long serialVersionUID = 1L;

    @Override
    public RowData map(RowData row) throws Exception {
      Thread.sleep(2);
      return row;
    }
  }

  /** 이벤트를 주어진 순서로 넣고 끝까지 돌린 뒤 gold 세 테이블을 조회한 결과. */
  private static Map<String, List<List<Object>>> run(
      Path directory, List<BehaviorEvent> events, boolean slowly) throws Exception {
    CollectingRowSink.clear();
    GoldBehaviorTopology.Targets targets = GoldTableFixture.create(directory);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(2);
    RowType silverType = SilverTableFixture.rowType();
    DataStream<RowData> silverRows =
        env.fromData(
            events.stream().map(SilverTableFixture::row).toList(), InternalTypeInfo.of(silverType));
    if (slowly) {
      silverRows = silverRows.map(new Slow(), InternalTypeInfo.of(silverType)).setParallelism(1);
    }
    GoldBehaviorTopology.build(
        silverRows, silverType, CdcBronzeTableFixture.empty(env), SETTINGS, targets);
    env.execute("gold-behavior-test");
    return GoldTableFixture.read(directory);
  }

  private static long at(int minutes, int seconds) {
    return NOON.plusSeconds(60L * minutes + seconds).toEpochMilli();
  }

  @Test
  @DisplayName("[GOLD-R1] [GOLD-R2] [GOLD-R3] [GOLD-R4] silver의 이벤트 8건이 세 테이블에 손으로 계산한 값으로 들어간다")
  void loadsTheThreeTablesWithHandComputedValues() throws Exception {
    List<BehaviorEvent> events =
        List.of(
            view("p1", "s1", NOON.plusSeconds(10)),
            view("p1", "s2", NOON.plusSeconds(20)),
            click("p1", "s1", NOON.plusSeconds(30)),
            addToCart("p1", 3, "s1", NOON.plusSeconds(65)),
            // 상품이 없는 조회: 상품 테이블에는 없다.
            view(null, "s2", NOON.plusSeconds(40)),
            onPlatform(view("p2", "s3", NOON.plusSeconds(50)), "IOS"),
            removeFromCart("p1", 1, "s1", NOON.plusSeconds(90)),
            event("UNKNOWN", null, null, "s3", NOON.plusSeconds(100)));

    Map<String, List<List<Object>>> tables = run(warehouse, events, false);

    assertThat(tables.get(GoldSchema.BEHAVIOR_COUNTS))
        .containsExactlyInAnyOrder(
            row(at(0, 0), "VIEW", "WEB", 3L),
            row(at(0, 0), "CLICK", "WEB", 1L),
            row(at(0, 0), "VIEW", "IOS", 1L),
            row(at(1, 0), "ADD_TO_CART", "WEB", 1L),
            row(at(1, 0), "REMOVE_FROM_CART", "WEB", 1L),
            row(at(1, 0), "UNKNOWN", "WEB", 1L));
    assertThat(tables.get(GoldSchema.PRODUCT_ACTIVITY))
        .containsExactlyInAnyOrder(
            row(at(0, 0), "p1", 2L, 1L, 0L, 0L, 0L, 0L, 3L),
            row(at(0, 0), "p2", 1L, 0L, 0L, 0L, 0L, 0L, 1L),
            row(at(1, 0), "p1", 0L, 0L, 1L, 1L, 3L, 1L, 2L));
    assertThat(tables.get(GoldSchema.SESSION_FUNNEL))
        .containsExactlyInAnyOrder(
            row("s1", 4L, at(0, 10), at(1, 30), at(0, 10), at(0, 30), at(1, 5)),
            row("s2", 2L, at(0, 20), at(0, 40), at(0, 20), null, null),
            row("s3", 2L, at(0, 50), at(1, 40), at(0, 50), null, null));
    // ClickHouse로 가는 행도 같다: 키마다 event_count가 가장 큰 행이 Iceberg의 행과 같다.
    assertThat(GoldTableFixture.latestReceived()).isEqualTo(tables);
  }

  @Test
  @DisplayName("[GOLD-R6] 같은 키의 값이 여러 번 고쳐 쓰여도 테이블을 조회하면 키마다 최신 값 하나만 나온다")
  void keepsOnlyTheLatestValueOfAKeyThatWasRewritten() throws Exception {
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < 400; i++) {
      events.add(view("p1", "s1", NOON.plusSeconds(i % 60)));
    }

    Map<String, List<List<Object>>> tables = run(warehouse, events, true);

    // 실행 도중에 같은 키의 값이 여러 번 나갔다.
    assertThat(CollectingRowSink.received(GoldSchema.PRODUCT_ACTIVITY)).hasSizeGreaterThan(1);
    assertThat(CollectingRowSink.received(GoldSchema.SESSION_FUNNEL)).hasSizeGreaterThan(1);
    assertThat(tables.get(GoldSchema.BEHAVIOR_COUNTS))
        .containsExactly(row(at(0, 0), "VIEW", "WEB", 400L));
    assertThat(tables.get(GoldSchema.PRODUCT_ACTIVITY))
        .containsExactly(row(at(0, 0), "p1", 400L, 0L, 0L, 0L, 0L, 0L, 400L));
    assertThat(tables.get(GoldSchema.SESSION_FUNNEL))
        .containsExactly(row("s1", 400L, at(0, 0), at(0, 59), at(0, 0), null, null));
    assertThat(GoldTableFixture.latestReceived()).isEqualTo(tables);
  }

  @Test
  @DisplayName("[GOLD-R7] 같은 100건을 발생 순서대로, 역순으로, 섞어서 넣어도 세 테이블의 최종 값이 같다")
  void resultDoesNotDependOnArrivalOrder() throws Exception {
    List<BehaviorEvent> inOrder = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      // 3초 간격으로 5분에 걸친다. 상품 5개, 세션 10개.
      String product = "p" + (i % 5);
      String session = "s" + (i % 10);
      inOrder.add(
          switch (i % 4) {
            case 0 -> view(product, session, NOON.plusSeconds(3L * i));
            case 1 -> click(product, session, NOON.plusSeconds(3L * i));
            case 2 -> addToCart(product, 1 + i % 3, session, NOON.plusSeconds(3L * i));
            default -> view(null, session, NOON.plusSeconds(3L * i));
          });
    }
    List<BehaviorEvent> reversed = new ArrayList<>(inOrder);
    Collections.reverse(reversed);
    List<BehaviorEvent> shuffled = new ArrayList<>(inOrder);
    Collections.shuffle(shuffled, new Random(7));

    Map<String, List<List<Object>>> first = run(warehouse.resolve("in-order"), inOrder, false);
    Map<String, List<List<Object>>> second = run(warehouse.resolve("reversed"), reversed, false);
    Map<String, List<List<Object>>> third = run(warehouse.resolve("shuffled"), shuffled, false);

    assertThat(first).isEqualTo(GoldTableFixture.expected(inOrder, LIMITS.window()));
    assertThat(first.get(GoldSchema.BEHAVIOR_COUNTS).stream().mapToLong(r -> (Long) r.get(3)).sum())
        .isEqualTo(100);
    assertThat(second).isEqualTo(first);
    assertThat(third).isEqualTo(first);
  }
}
