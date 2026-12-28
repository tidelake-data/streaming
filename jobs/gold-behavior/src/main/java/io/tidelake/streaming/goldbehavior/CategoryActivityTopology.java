package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.goldbehavior.function.CdcRows;
import io.tidelake.streaming.goldbehavior.function.EmittedAt;
import io.tidelake.streaming.goldbehavior.function.GoldRows;
import io.tidelake.streaming.goldbehavior.function.GoldTypes;
import io.tidelake.streaming.goldbehavior.function.ProductJoinFunction;
import io.tidelake.streaming.goldbehavior.function.ReplicateVersions;
import io.tidelake.streaming.goldbehavior.function.SaltedKey;
import io.tidelake.streaming.goldbehavior.model.Attribution;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.KeyedVersion;
import io.tidelake.streaming.goldbehavior.rule.CategoryActivity;
import io.tidelake.streaming.goldbehavior.rule.ProductActivity;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * gold-behavior의 넷째 갈래: 이벤트와 주문에 그 시각의 상품 판을 붙여 gold.category_activity_1m을 만든다(ENRICH-R1~R9,
 * ENRICHOPS-R1~R4). 로직은 없다.
 *
 * <pre>
 * 이벤트(product_id 있음) ─┐
 * bronze.cdc_orders ───────┴ union → keyBy(상품, 분산 번호) ← 판(분산 번호마다 복제) ← bronze.cdc_products
 *                                     결합 → 1차 부분 합(구간, 카테고리, 분산 번호) → 2차 합(구간, 카테고리) → 내보낸 시각 → Iceberg, ClickHouse
 * </pre>
 *
 * <p>새 잡이나 새 컨테이너 없이 이벤트 source와 집계·내보내기 연산자를 다시 쓴다(메인 레포 설계 014). 기존 갈래의 uid는 바뀌지 않고 새 연산자는 새 uid를
 * 가져, 옛 체크포인트에서 다시 뜨면 새 연산자만 상태 없이 시작한다.
 */
final class CategoryActivityTopology {
  private static final String NAME = "categories";

  private CategoryActivityTopology() {}

  static void build(
      DataStream<BehaviorEvent> events,
      GoldBehaviorTopology.Cdc cdc,
      GoldBehaviorTopology.Settings settings,
      GoldBehaviorTopology.Target target) {
    DataStream<Attribution> attributions =
        join(facts(events, cdc, settings.buckets()), versions(cdc, settings.buckets()), settings);
    DataStream<Tuple2<CategoryKey, CategorySum>> sums =
        GoldBehaviorTopology.windowed(
            attributions,
            NAME,
            new GoldBehaviorTopology.Aggregation<Attribution, CategoryKey, CategorySum>(
                new SaltedKey<>(Attribution::key, Attribution::bucket),
                GoldTypes.CATEGORY_KEY,
                Attribution::sum,
                CategoryActivity::merge,
                GoldTypes.CATEGORY_SUM),
            settings);
    DataStream<Tuple3<CategoryKey, CategorySum, Long>> stamped =
        sums.map(
                new EmittedAt<CategoryKey, CategorySum>(System::currentTimeMillis),
                GoldTypes.emitted(GoldTypes.CATEGORY_KEY, GoldTypes.CATEGORY_SUM))
            .uid(GoldBehaviorTopology.UID_PREFIX + NAME + "-emitted-at")
            .name(NAME + "-emitted-at");
    GoldBehaviorTopology.load(
        stamped, GoldRows.categories(GoldBehaviorTopology.columns(target)), NAME, target);
  }

  /** 상품이 있는 이벤트와 주문 레코드. */
  private static DataStream<Fact> facts(
      DataStream<BehaviorEvent> events, GoldBehaviorTopology.Cdc cdc, int buckets) {
    DataStream<Fact> eventFacts =
        events
            .filter(ProductActivity::hasProduct)
            .uid(GoldBehaviorTopology.UID_PREFIX + "enrich-with-product")
            .name("enrich-with-product")
            .map(event -> CategoryActivity.fact(event, buckets), GoldTypes.FACT)
            .uid(GoldBehaviorTopology.UID_PREFIX + "event-facts")
            .name("event-facts");
    DataStream<Fact> orderFacts =
        cdc.orders()
            .map(CdcRows.orders(cdc.ordersType(), buckets), GoldTypes.FACT)
            .uid(GoldBehaviorTopology.UID_PREFIX + "order-facts")
            .name("order-facts");
    return eventFacts.union(orderFacts);
  }

  /** 삭제가 아닌 상품 레코드의 판을 분산 번호마다 복제한 것. */
  private static DataStream<KeyedVersion> versions(GoldBehaviorTopology.Cdc cdc, int buckets) {
    return cdc.products()
        .flatMap(CdcRows.products(cdc.productsType()), GoldTypes.PRODUCT_RECORD)
        .uid(GoldBehaviorTopology.UID_PREFIX + "product-versions")
        .name("product-versions")
        .flatMap(new ReplicateVersions(buckets), GoldTypes.KEYED_VERSION)
        .uid(GoldBehaviorTopology.UID_PREFIX + "replicate-versions")
        .name("replicate-versions");
  }

  /** 키는 (상품, 분산 번호)다. 한 상품에 이벤트가 몰려도 분산 번호로 나뉜다(ENRICHOPS-R2). */
  private static DataStream<Attribution> join(
      DataStream<Fact> facts,
      DataStream<KeyedVersion> versions,
      GoldBehaviorTopology.Settings settings) {
    return facts
        .connect(versions)
        .keyBy(
            fact -> Tuple2.of(fact.productId(), fact.bucket()),
            version -> Tuple2.of(version.productId(), version.bucket()),
            GoldTypes.JOIN_KEY)
        .process(
            new ProductJoinFunction(settings.limits(), settings.correction()),
            GoldTypes.ATTRIBUTION)
        .uid(GoldBehaviorTopology.UID_PREFIX + NAME + "-join")
        .name(NAME + "-join");
  }
}
