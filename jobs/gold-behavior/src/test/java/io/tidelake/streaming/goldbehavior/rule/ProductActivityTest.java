package io.tidelake.streaming.goldbehavior.rule;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.addToCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.click;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.event;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.removeFromCart;
import static io.tidelake.streaming.goldbehavior.BehaviorEvents.view;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ProductActivityTest {
  private static final Duration MINUTE = Duration.ofMinutes(1);

  private static ProductSum sum(List<BehaviorEvent> events) {
    return events.stream().map(ProductActivity::of).reduce(ProductActivity::merge).orElseThrow();
  }

  @Test
  @DisplayName("[GOLD-R3] 상품이 있는 이벤트는 구간과 상품으로 묶이고, 상품이 없는 이벤트는 들어가지 않는다")
  void keysEventsWithAProductByWindowAndProduct() {
    BehaviorEvent withProduct = view("product-7", "session-1", NOON.plusSeconds(59));
    BehaviorEvent withoutProduct = view(null, "session-1", NOON);

    assertThat(ProductActivity.hasProduct(withProduct)).isTrue();
    assertThat(ProductActivity.hasProduct(withoutProduct)).isFalse();
    assertThat(ProductActivity.key(withProduct, MINUTE))
        .isEqualTo(new ProductKey(NOON.toEpochMilli(), "product-7"));
  }

  @Test
  @DisplayName("[GOLD-R3] 이벤트 하나는 자기 종류의 건수 1과 이벤트 수 1이 되고, 담기와 빼기는 수량을 더한다")
  void oneEventCountsOnceUnderItsType() {
    assertThat(ProductActivity.of(view("p", "s", NOON)))
        .isEqualTo(new ProductSum(1, 0, 0, 0, 0, 0, 1));
    assertThat(ProductActivity.of(click("p", "s", NOON)))
        .isEqualTo(new ProductSum(0, 1, 0, 0, 0, 0, 1));
    assertThat(ProductActivity.of(addToCart("p", 3, "s", NOON)))
        .isEqualTo(new ProductSum(0, 0, 1, 0, 3, 0, 1));
    assertThat(ProductActivity.of(removeFromCart("p", 2, "s", NOON)))
        .isEqualTo(new ProductSum(0, 0, 0, 1, 0, 2, 1));
  }

  @Test
  @DisplayName("[GOLD-R3] 네 종류 밖의 행동은 이벤트 수에만 세고, 조회의 수량은 더하지 않는다")
  void otherTypesCountOnlyAsEvents() {
    assertThat(ProductActivity.of(event("UNKNOWN", "p", 5, "s", NOON)))
        .isEqualTo(new ProductSum(0, 0, 0, 0, 0, 0, 1));
    assertThat(ProductActivity.of(event("VIEW", "p", 5, "s", NOON)))
        .isEqualTo(new ProductSum(1, 0, 0, 0, 0, 0, 1));
  }

  @Test
  @DisplayName("[GOLD-R3] 수량이 없는 담기는 건수만 센다")
  void missingQuantityAddsNothing() {
    assertThat(ProductActivity.of(event("ADD_TO_CART", "p", null, "s", NOON)))
        .isEqualTo(new ProductSum(0, 0, 1, 0, 0, 0, 1));
  }

  @Test
  @DisplayName("[GOLD-R3] 조회 3, 클릭 2, 담기 2(수량 1과 4), 빼기 1(수량 2)을 합치면 손으로 센 값이 나온다")
  void mergingAddsEveryColumn() {
    List<BehaviorEvent> events =
        List.of(
            view("p", "s1", NOON),
            view("p", "s2", NOON.plusSeconds(1)),
            view("p", "s3", NOON.plusSeconds(2)),
            click("p", "s1", NOON.plusSeconds(3)),
            click("p", "s2", NOON.plusSeconds(4)),
            addToCart("p", 1, "s1", NOON.plusSeconds(5)),
            addToCart("p", 4, "s2", NOON.plusSeconds(6)),
            removeFromCart("p", 2, "s2", NOON.plusSeconds(7)));

    assertThat(sum(events)).isEqualTo(new ProductSum(3, 2, 2, 1, 5, 2, 8));
  }

  @Test
  @DisplayName("[GOLD-R7] 같은 이벤트를 어떤 순서로, 어떻게 나눠 합쳐도 값이 같다")
  void mergeDoesNotDependOnOrderOrGrouping() {
    List<BehaviorEvent> events = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      events.add(
          switch (i % 4) {
            case 0 -> view("p", "s", NOON.plusSeconds(i));
            case 1 -> click("p", "s", NOON.plusSeconds(i));
            case 2 -> addToCart("p", i, "s", NOON.plusSeconds(i));
            default -> removeFromCart("p", i, "s", NOON.plusSeconds(i));
          });
    }
    List<BehaviorEvent> shuffled = new ArrayList<>(events);
    Collections.shuffle(shuffled, new Random(7));

    ProductSum inOrder = sum(events);
    ProductSum outOfOrder = sum(shuffled);
    ProductSum inTwoParts =
        ProductActivity.merge(sum(shuffled.subList(0, 13)), sum(shuffled.subList(13, 40)));

    assertThat(inOrder.eventCount()).isEqualTo(40);
    assertThat(outOfOrder).isEqualTo(inOrder);
    assertThat(inTwoParts).isEqualTo(inOrder);
  }
}
