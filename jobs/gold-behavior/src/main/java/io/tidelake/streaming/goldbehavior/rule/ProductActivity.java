package io.tidelake.streaming.goldbehavior.rule;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import java.time.Duration;

/** 구간과 상품별 행동 종류별 건수와 담은·뺀 수량(GOLD-R3). */
public final class ProductActivity {
  private ProductActivity() {}

  /** 상품이 있는 이벤트만 이 집계에 들어간다. */
  public static boolean hasProduct(BehaviorEvent event) {
    return event.productId() != null;
  }

  public static ProductKey key(BehaviorEvent event, Duration window) {
    return new ProductKey(Windows.startOf(event.occurredAtMs(), window), event.productId());
  }

  /** 이벤트 하나의 몫. */
  public static ProductSum of(BehaviorEvent event) {
    // silver는 수량 없는 담기와 빼기를 걸러 내지만, 여기서도 null로 죽지 않게 0으로 본다.
    long quantity = event.quantity() == null ? 0 : event.quantity();
    return switch (event.eventType()) {
      case "VIEW" -> new ProductSum(1, 0, 0, 0, 0, 0, 1);
      case "CLICK" -> new ProductSum(0, 1, 0, 0, 0, 0, 1);
      case "ADD_TO_CART" -> new ProductSum(0, 0, 1, 0, quantity, 0, 1);
      case "REMOVE_FROM_CART" -> new ProductSum(0, 0, 0, 1, 0, quantity, 1);
      // 모르는 종류(UNKNOWN)는 이벤트 수에만 센다.
      default -> new ProductSum(0, 0, 0, 0, 0, 0, 1);
    };
  }

  /** 두 합을 더한다. 더하기라 묶는 순서와 무관하다(GOLD-R7). */
  public static ProductSum merge(ProductSum left, ProductSum right) {
    return new ProductSum(
        left.viewCount() + right.viewCount(),
        left.clickCount() + right.clickCount(),
        left.addToCartCount() + right.addToCartCount(),
        left.removeFromCartCount() + right.removeFromCartCount(),
        left.addQuantity() + right.addQuantity(),
        left.removeQuantity() + right.removeQuantity(),
        left.eventCount() + right.eventCount());
  }
}
