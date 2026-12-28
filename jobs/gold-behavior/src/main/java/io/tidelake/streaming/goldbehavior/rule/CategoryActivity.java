package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.Attribution;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.Units;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

/** 이벤트·주문에 그 시각의 상품 정보를 붙인 몫과 합치기(ENRICH-R4, R5). 값은 더하기만 써서 순서와 무관하다(ENRICH-R6). */
public final class CategoryActivity {
  /** 그 시각에 알려진 판이 없을 때의 카테고리(ENRICH-R2). 가격은 0이다. */
  public static final String UNKNOWN = "UNKNOWN";

  private static final long MICROS_PER_MILLI = 1_000;

  private CategoryActivity() {}

  /** 상품이 있는 이벤트 하나를 결합의 입력으로. 분산 번호는 event_id에서 만든다(ENRICHOPS-R2). */
  public static Fact fact(BehaviorEvent event, int buckets) {
    return new Fact(
        event.productId(),
        Skew.bucketOf(event.eventId(), buckets),
        event.occurredAtMs() * MICROS_PER_MILLI,
        units(event),
        null);
  }

  /** 이벤트 하나의 몫. 빼기와 모르는 종류는 이벤트 수에만 든다(ENRICH-R4). */
  private static Units units(BehaviorEvent event) {
    // silver는 수량 없는 담기를 걸러 내지만, 여기서도 null로 죽지 않게 0으로 본다.
    long quantity = event.quantity() == null ? 0 : event.quantity();
    return switch (event.eventType()) {
      case "VIEW" -> new Units(1, 0, 0, 0, 1, 0, 0);
      case "CLICK" -> new Units(0, 1, 0, 0, 1, 0, 0);
      case "ADD_TO_CART" -> new Units(0, 0, 1, quantity, 1, 0, 0);
      default -> new Units(0, 0, 0, 0, 1, 0, 0);
    };
  }

  /** 시각 atUs의 몫을 그 시각의 판(versions에서 고른다)으로 구간과 카테고리에 붙인다. 판이 없으면 UNKNOWN, 가격 0이다. */
  public static Attribution attribute(
      long atUs, int bucket, Units units, List<ProductVersion> versions, Duration window) {
    Optional<ProductVersion> version = ProductVersions.at(versions, atUs);
    String category = version.map(ProductVersion::category).orElse(UNKNOWN);
    long price = version.map(ProductVersion::price).orElse(0L);
    return new Attribution(
        new CategoryKey(Windows.startOf(Windows.millisOf(atUs), window), category),
        bucket,
        new CategorySum(
            units.views(),
            units.clicks(),
            units.addsToCart(),
            units.addQuantity() * price,
            units.events(),
            units.orders(),
            units.orderAmount()));
  }

  /** 판 목록이 before에서 after로 바뀔 때 시각 atUs의 카테고리나 가격이 달라지는지. 같으면 고칠 몫이 없다. */
  public static boolean changesAt(
      List<ProductVersion> before, List<ProductVersion> after, long atUs) {
    return !pricing(before, atUs).equals(pricing(after, atUs));
  }

  private static List<Object> pricing(List<ProductVersion> versions, long atUs) {
    return ProductVersions.at(versions, atUs)
        .<List<Object>>map(version -> List.of(version.category(), version.price()))
        .orElse(List.of(UNKNOWN, 0L));
  }

  public static Units merge(Units left, Units right) {
    return new Units(
        left.views() + right.views(),
        left.clicks() + right.clicks(),
        left.addsToCart() + right.addsToCart(),
        left.addQuantity() + right.addQuantity(),
        left.events() + right.events(),
        left.orders() + right.orders(),
        left.orderAmount() + right.orderAmount());
  }

  public static Units negate(Units units) {
    return new Units(
        -units.views(),
        -units.clicks(),
        -units.addsToCart(),
        -units.addQuantity(),
        -units.events(),
        -units.orders(),
        -units.orderAmount());
  }

  public static boolean isZero(Units units) {
    return units.equals(new Units(0, 0, 0, 0, 0, 0, 0));
  }

  /** 두 합을 더한다. 부호가 있는 더하기라 묶는 순서와 무관하다(ENRICH-R6). */
  public static CategorySum merge(CategorySum left, CategorySum right) {
    return new CategorySum(
        left.viewCount() + right.viewCount(),
        left.clickCount() + right.clickCount(),
        left.addToCartCount() + right.addToCartCount(),
        left.addAmount() + right.addAmount(),
        left.eventCount() + right.eventCount(),
        left.orderCount() + right.orderCount(),
        left.orderAmount() + right.orderAmount());
  }

  /** 시각 atUs의 몫을 결합 버퍼에 들고 있는 기한: 시각 + 보정 기간 + 순서 어긋남 허용(ENRICH-R9). */
  public static long bufferExpiresAt(long atUs, Limits limits, Duration correction) {
    return Windows.millisOf(atUs) + correction.toMillis() + limits.outOfOrderness().toMillis();
  }
}
