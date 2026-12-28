package io.tidelake.streaming.goldbehavior.rule;

import static io.tidelake.streaming.goldbehavior.BehaviorEvents.NOON;
import static io.tidelake.streaming.goldbehavior.Enrichments.CORRECTION;
import static io.tidelake.streaming.goldbehavior.Enrichments.LIMITS;
import static io.tidelake.streaming.goldbehavior.Enrichments.addToCart;
import static io.tidelake.streaming.goldbehavior.Enrichments.at;
import static io.tidelake.streaming.goldbehavior.Enrichments.micros;
import static io.tidelake.streaming.goldbehavior.Enrichments.millis;
import static io.tidelake.streaming.goldbehavior.Enrichments.version;
import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.goldbehavior.BehaviorEvents;
import io.tidelake.streaming.goldbehavior.model.Attribution;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.model.Units;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class CategoryActivityTest {
  private static final Duration WINDOW = Duration.ofMinutes(1);
  private static final List<ProductVersion> PRICE_CHANGE =
      List.of(version(5, at(10, 0), "A", 1000), version(9, at(10, 5), "A", 2000));

  private static Fact factOf(BehaviorEvent event) {
    return CategoryActivity.fact(event, 16);
  }

  @Test
  @DisplayName("[ENRICH-R4] 이벤트는 종류별 건수와 담은 수량, 이벤트 수로 세고 빼기와 모르는 종류는 이벤트 수에만 든다")
  void countsAnEventByItsType() {
    Fact view = factOf(BehaviorEvents.view("p1", "s", NOON));
    Fact click = factOf(BehaviorEvents.click("p1", "s", NOON));
    Fact add = factOf(BehaviorEvents.addToCart("p1", 3, "s", NOON));
    Fact remove = factOf(BehaviorEvents.removeFromCart("p1", 2, "s", NOON));
    Fact unknown = factOf(BehaviorEvents.event("UNKNOWN", "p1", null, "s", NOON));

    assertThat(view.units()).isEqualTo(new Units(1, 0, 0, 0, 1, 0, 0));
    assertThat(click.units()).isEqualTo(new Units(0, 1, 0, 0, 1, 0, 0));
    assertThat(add.units()).isEqualTo(new Units(0, 0, 1, 3, 1, 0, 0));
    assertThat(remove.units()).isEqualTo(new Units(0, 0, 0, 0, 1, 0, 0));
    assertThat(unknown.units()).isEqualTo(new Units(0, 0, 0, 0, 1, 0, 0));
  }

  @Test
  @DisplayName("[ENRICH-R4] [ENRICHOPS-R2] 이벤트의 시각은 발생 시각의 마이크로초이고 분산 번호는 event_id에서 만든다")
  void aFactKeepsTheProductTimeAndBucketOfTheEvent() {
    BehaviorEvent event = BehaviorEvents.view("p1", "s", NOON.plusMillis(1_234));

    Fact fact = factOf(event);

    assertThat(fact.productId()).isEqualTo("p1");
    assertThat(fact.atUs()).isEqualTo(micros(NOON.plusMillis(1_234)));
    assertThat(fact.bucket()).isEqualTo(Skew.bucketOf(event.eventId(), 16));
    assertThat(fact.order()).isNull();
  }

  @Test
  @DisplayName(
      "[ENRICH-R4] 가격이 10:05에 1000에서 2000으로 바뀐 상품에 수량 2의 담기가 10:04, 10:06이면 담은 금액은 2000, 4000이다")
  void multipliesTheQuantityByThePriceAtThatTime() {
    Attribution before =
        CategoryActivity.attribute(at(10, 4), 3, addToCart(2), PRICE_CHANGE, WINDOW);
    Attribution after =
        CategoryActivity.attribute(at(10, 6), 3, addToCart(2), PRICE_CHANGE, WINDOW);

    assertThat(before)
        .isEqualTo(
            new Attribution(
                new CategoryKey(millis(at(10, 4)), "A"),
                3,
                new CategorySum(0, 0, 1, 2000, 1, 0, 0)));
    assertThat(after.key()).isEqualTo(new CategoryKey(millis(at(10, 6)), "A"));
    assertThat(after.sum().addAmount()).isEqualTo(4000);
  }

  @Test
  @DisplayName("[ENRICH-R2] 그 시각의 판이 없으면 카테고리는 UNKNOWN, 가격은 0이다")
  void usesUnknownAndZeroPriceWithoutAVersion() {
    Attribution early =
        CategoryActivity.attribute(at(9, 59), 0, addToCart(2), PRICE_CHANGE, WINDOW);

    assertThat(early.key().category()).isEqualTo(CategoryActivity.UNKNOWN);
    assertThat(early.sum()).isEqualTo(new CategorySum(0, 0, 1, 0, 1, 0, 0));
  }

  @Test
  @DisplayName("[ENRICH-R5] 주문의 몫은 주문 수와 금액이다")
  void carriesOrderCountsAndAmounts() {
    Attribution order =
        CategoryActivity.attribute(
            at(10, 1), 0, new Units(0, 0, 0, 0, 0, 1, 30000), PRICE_CHANGE, WINDOW);

    assertThat(order.sum()).isEqualTo(new CategorySum(0, 0, 0, 0, 0, 1, 30000));
  }

  @Test
  @DisplayName("[ENRICH-R6] 판이 바뀌어 카테고리나 가격이 달라지는 시각만 고친다")
  void detectsWhetherANewVersionChangesTheAttribution() {
    List<ProductVersion> withCategoryChange =
        List.of(version(5, at(10, 0), "A", 1000), version(11, at(10, 3), "B", 1000));
    List<ProductVersion> sameValues =
        List.of(version(5, at(10, 0), "A", 1000), version(11, at(10, 3), "A", 1000));
    List<ProductVersion> first = List.of(version(5, at(10, 0), "A", 1000));

    assertThat(CategoryActivity.changesAt(first, withCategoryChange, at(10, 4))).isTrue();
    assertThat(CategoryActivity.changesAt(first, withCategoryChange, at(10, 2))).isFalse();
    assertThat(CategoryActivity.changesAt(first, sameValues, at(10, 4))).isFalse();
    assertThat(CategoryActivity.changesAt(List.of(), first, at(10, 4))).isTrue();
    assertThat(CategoryActivity.changesAt(first, PRICE_CHANGE, at(10, 6))).isTrue();
  }

  @Test
  @DisplayName("[ENRICH-R6] 몫은 부호가 있는 더하기로 합쳐 빼는 몫이 앞서 더한 몫을 지운다")
  void mergesAndNegates() {
    Units units = new Units(1, 2, 3, 4, 5, 6, 7);

    assertThat(CategoryActivity.merge(units, units)).isEqualTo(new Units(2, 4, 6, 8, 10, 12, 14));
    assertThat(
            CategoryActivity.isZero(CategoryActivity.merge(units, CategoryActivity.negate(units))))
        .isTrue();
    assertThat(CategoryActivity.isZero(units)).isFalse();
    assertThat(CategoryActivity.isZero(new Units(0, 0, 0, 0, 0, 0, 1))).isFalse();
    assertThat(
            CategoryActivity.merge(
                new CategorySum(1, 2, 3, 4, 5, 6, 7), new CategorySum(-1, 0, 1, -4, 2, -6, 3)))
        .isEqualTo(new CategorySum(0, 2, 4, 0, 7, 0, 10));
  }

  @Test
  @DisplayName("[ENRICH-R9] 버퍼의 기한은 시각 + 보정 기간 + 순서 어긋남 허용이다")
  void bufferDeadline() {
    assertThat(CategoryActivity.bufferExpiresAt(at(10, 0) + 999, LIMITS, CORRECTION))
        .isEqualTo(millis(at(10, 11)));
  }
}
