package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.OrderChange;
import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.ProductChange;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * gold.category_activity_1m의 기대 행을 spec의 규칙(ENRICH-R2~R5)대로 직접 계산하고, 테이블과 가짜 ClickHouse sink가 받은 행을
 * 같은 모양으로 읽는다.
 *
 * <p>잡의 rule을 쓰지 않고 따로 계산한다(같은 실수를 두 번 하지 않게). 행은 (구간 시작 밀리초, 카테고리, 건수 7개)이고 emitted_at은 비교하지 않는다.
 * 모든 건수가 0인 행은 없는 행으로 본다(spec ENRICHOPS-R8).
 */
final class CategoryExpectations {
  private static final int COUNTS = 7;
  private static final int EMITTED_AT = 9;

  private CategoryExpectations() {}

  static List<List<Object>> expected(
      List<BehaviorEvent> events,
      List<ProductChange> products,
      List<OrderChange> orders,
      Duration window) {
    Map<List<Object>, long[]> totals = new HashMap<>();
    for (BehaviorEvent event : events) {
      if (event.productId() == null) {
        continue;
      }
      Instant at = Instant.ofEpochMilli(event.occurredAtMs());
      long[] sum =
          totals.computeIfAbsent(
              key(products, event.productId(), at, window), k -> new long[COUNTS]);
      long price = price(products, event.productId(), at);
      long quantity = event.quantity() == null ? 0 : event.quantity();
      switch (event.eventType()) {
        case "VIEW" -> sum[0]++;
        case "CLICK" -> sum[1]++;
        case "ADD_TO_CART" -> {
          sum[2]++;
          sum[3] += quantity * price;
        }
        default -> {
          // 이벤트 수에만 든다.
        }
      }
      sum[4]++;
    }
    for (OrderChange order : latestOrders(orders)) {
      if (order.op().equals("d") || order.status().equals("CANCELLED")) {
        continue;
      }
      long[] sum =
          totals.computeIfAbsent(
              key(products, order.productId(), order.orderedAt(), window), k -> new long[COUNTS]);
      sum[5]++;
      sum[6] += order.amount();
    }
    List<List<Object>> rows = new ArrayList<>();
    totals.forEach((key, sum) -> rows.add(row(key, sum)));
    return nonZero(rows);
  }

  /** 시각 at의 판: 삭제가 아닌 레코드 가운데 updated_at이 at 이하이고 lsn이 가장 큰 것(ENRICH-R2, R3). */
  private static Optional<ProductChange> versionAt(
      List<ProductChange> products, String productId, Instant at) {
    return products.stream()
        .filter(change -> change.productId().equals(productId))
        .filter(change -> !change.op().equals("d"))
        .filter(change -> !change.updatedAt().isAfter(at))
        .max(Comparator.comparingLong(ProductChange::lsn));
  }

  private static List<Object> key(
      List<ProductChange> products, String productId, Instant at, Duration window) {
    long windowMs = window.toMillis();
    long start = Math.floorDiv(at.toEpochMilli(), windowMs) * windowMs;
    String category =
        versionAt(products, productId, at).map(ProductChange::category).orElse("UNKNOWN");
    return List.of(start, category);
  }

  private static long price(List<ProductChange> products, String productId, Instant at) {
    return versionAt(products, productId, at).map(ProductChange::price).orElse(0L);
  }

  /** 주문마다 lsn이 가장 큰 레코드(원천의 현재 상태). */
  private static List<OrderChange> latestOrders(List<OrderChange> orders) {
    Map<String, OrderChange> latest = new HashMap<>();
    for (OrderChange order : orders) {
      latest.merge(order.orderId(), order, (kept, next) -> next.lsn() > kept.lsn() ? next : kept);
    }
    return new ArrayList<>(latest.values());
  }

  private static List<Object> row(List<Object> key, long[] sum) {
    List<Object> row = new ArrayList<>(key);
    Arrays.stream(sum).forEach(row::add);
    return row;
  }

  /** 테이블의 행(emitted_at을 뺀 것). 0뿐인 행도 그대로 둔다. */
  static List<List<Object>> read(Path warehouse) throws Exception {
    List<List<Object>> rows = new ArrayList<>();
    for (List<Object> row : GoldTableFixture.readTable(warehouse, GoldSchema.CATEGORY_ACTIVITY)) {
      rows.add(row.subList(0, EMITTED_AT));
    }
    return GoldTableFixture.sorted(rows);
  }

  /** 가짜 ClickHouse sink가 받은 행 가운데 키마다 emitted_at이 가장 큰 행(ReplacingMergeTree(emitted_at)가 남기는 행). */
  static List<List<Object>> latestReceived() {
    Map<List<Object>, List<Object>> latest = new HashMap<>();
    for (List<Object> received : CollectingRowSink.received(GoldSchema.CATEGORY_ACTIVITY)) {
      // 같은 버전이면 나중에 받은 행이 남는다(ReplacingMergeTree와 같다).
      latest.merge(
          received.subList(0, 2),
          received,
          (kept, next) -> (Long) next.get(EMITTED_AT) >= (Long) kept.get(EMITTED_AT) ? next : kept);
    }
    List<List<Object>> rows = new ArrayList<>();
    latest.values().forEach(row -> rows.add(row.subList(0, EMITTED_AT)));
    return GoldTableFixture.sorted(rows);
  }

  static List<List<Object>> nonZero(List<List<Object>> rows) {
    List<List<Object>> kept = new ArrayList<>();
    for (List<Object> row : rows) {
      if (row.subList(2, 2 + COUNTS).stream().anyMatch(value -> (Long) value != 0)) {
        kept.add(row);
      }
    }
    return GoldTableFixture.sorted(kept);
  }
}
