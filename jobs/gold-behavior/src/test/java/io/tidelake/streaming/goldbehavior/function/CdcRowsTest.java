package io.tidelake.streaming.goldbehavior.function;

import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.order;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.orderDeleted;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.product;
import static io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture.productDeleted;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.goldbehavior.CdcBronzeTableFixture;
import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.OrderChange;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.rule.Skew;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class CdcRowsTest {
  private static final RowType PRODUCTS =
      CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.PRODUCTS);
  private static final RowType ORDERS = CdcBronzeTableFixture.rowType(CdcBronzeTableFixture.ORDERS);
  private static final Instant UPDATED = Instant.parse("2026-12-24T01:10:00.123456Z");
  // 2026-12-24T01:10:00.123456Z의 마이크로초.
  private static final long UPDATED_US = 1_798_074_600_123_456L;

  private static List<Tuple2<String, ProductVersion>> products(RowData row) throws Exception {
    List<Tuple2<String, ProductVersion>> out = new ArrayList<>();
    CdcRows.products(PRODUCTS)
        .flatMap(
            row,
            new Collector<>() {
              @Override
              public void collect(Tuple2<String, ProductVersion> record) {
                out.add(record);
              }

              @Override
              public void close() {
                // 모을 뿐이다.
              }
            });
    return out;
  }

  @Test
  @DisplayName("[ENRICH-R2] 상품 레코드는 lsn, updated_at(마이크로초), 카테고리, 가격의 판이 된다")
  void aProductRecordBecomesAVersion() throws Exception {
    assertThat(products(CdcBronzeTableFixture.row(product("p1", "BOOKS", 1500, UPDATED, 42))))
        .containsExactly(Tuple2.of("p1", new ProductVersion(42, UPDATED_US, "BOOKS", 1500)));
  }

  @Test
  @DisplayName("[ENRICH-R3] 상품의 삭제 레코드는 판을 만들지 않는다")
  void aProductDeleteMakesNoVersion() throws Exception {
    assertThat(products(CdcBronzeTableFixture.row(productDeleted("p1", "BOOKS", 1, UPDATED, 43))))
        .isEmpty();
  }

  @Test
  @DisplayName("[ENRICH-R5] [ENRICHOPS-R2] 주문 레코드는 주문 시각, 집계 여부, 금액과 order_id의 분산 번호를 가진다")
  void anOrderRecordBecomesAFact() throws Exception {
    Fact created =
        CdcRows.orders(ORDERS, 16)
            .map(CdcBronzeTableFixture.row(order("o1", "p1", 30000, "CREATED", UPDATED, 7)));
    Fact cancelled =
        CdcRows.orders(ORDERS, 16)
            .map(CdcBronzeTableFixture.row(order("o1", "p1", 30000, "CANCELLED", UPDATED, 8)));
    Fact deleted =
        CdcRows.orders(ORDERS, 16)
            .map(CdcBronzeTableFixture.row(orderDeleted("o1", "p1", 30000, UPDATED, 9)));

    assertThat(created)
        .isEqualTo(
            new Fact(
                "p1",
                Skew.bucketOf("o1", 16),
                UPDATED_US,
                null,
                new OrderChange("o1", 7, true, 30000)));
    assertThat(cancelled.order().counted()).isFalse();
    assertThat(deleted.order().counted()).isFalse();
  }

  @Test
  @DisplayName("[ENRICH-R2] 위치 값이나 시각을 읽을 수 없는 행은 잡을 멈춘다(격리는 cdc-tables가 한다)")
  void rejectsRowsWithoutPositionOrTime() {
    GenericRowData noLsn =
        (GenericRowData) CdcBronzeTableFixture.row(product("p1", "BOOKS", 1, UPDATED, 1));
    noLsn.setField(PRODUCTS.getFieldIndex("source_lsn"), null);
    GenericRowData badTime =
        (GenericRowData) CdcBronzeTableFixture.row(order("o1", "p1", 1, "CREATED", UPDATED, 1));
    badTime.setField(
        ORDERS.getFieldIndex("ordered_at"),
        org.apache.flink.table.data.StringData.fromString("yesterday"));

    assertThatThrownBy(() -> products(noLsn))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("source_lsn");
    assertThatThrownBy(() -> CdcRows.orders(ORDERS, 16).map(badTime))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ordered_at");
  }
}
