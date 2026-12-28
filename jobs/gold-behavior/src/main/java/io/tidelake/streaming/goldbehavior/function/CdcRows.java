package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.Fact;
import io.tidelake.streaming.goldbehavior.model.OrderChange;
import io.tidelake.streaming.goldbehavior.model.ProductVersion;
import io.tidelake.streaming.goldbehavior.rule.OrderFacts;
import io.tidelake.streaming.goldbehavior.rule.ProductVersions;
import io.tidelake.streaming.goldbehavior.rule.Skew;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;

/**
 * bronze.cdc_products, bronze.cdc_orders의 행에서 결합에 쓰는 값만 꺼낸다. 컬럼은 이름으로 찾아 두고 행마다 자리로 읽는다.
 *
 * <p>bronze의 시각 컬럼은 커넥터가 낸 ISO-8601 문자열이라 마이크로초 정수로 바꾼다. 위치 값이나 시각을 읽지 못하는 행은 예외로 잡을 멈춘다. bronze의
 * 행은 cdc-tables가 규칙을 통과시킨 것이라 이런 행은 오지 않아야 한다(격리는 cdc-tables의 일이다, 메인 레포 설계 014).
 */
public final class CdcRows {
  private static final long MICROS_PER_SECOND = 1_000_000;
  private static final long NANOS_PER_MICRO = 1_000;

  private CdcRows() {}

  /** 상품 행을 (상품, 판)으로. 삭제 레코드는 판을 만들지 않는다(ENRICH-R3). */
  public static FlatMapFunction<RowData, Tuple2<String, ProductVersion>> products(RowType type) {
    return new ProductRows(type);
  }

  /** 주문 행을 결합의 입력으로. 분산 번호는 order_id에서 만들어 같은 주문은 같은 키로 간다(ENRICHOPS-R2). */
  public static MapFunction<RowData, Fact> orders(RowType type, int buckets) {
    return new OrderRows(type, buckets);
  }

  private static final class ProductRows
      implements FlatMapFunction<RowData, Tuple2<String, ProductVersion>> {
    private static final long serialVersionUID = 1L;

    private final int productId;
    private final int category;
    private final int price;
    private final int updatedAt;
    private final int op;
    private final int sourceLsn;

    ProductRows(RowType type) {
      productId = index(type, "product_id");
      category = index(type, "category");
      price = index(type, "price");
      updatedAt = index(type, "updated_at");
      op = index(type, "op");
      sourceLsn = index(type, "source_lsn");
    }

    @Override
    public void flatMap(RowData row, Collector<Tuple2<String, ProductVersion>> out) {
      if (!ProductVersions.isVersion(text(row, op))) {
        return;
      }
      out.collect(
          Tuple2.of(
              text(row, productId),
              new ProductVersion(
                  lsn(row, sourceLsn),
                  micros(row, updatedAt, "updated_at"),
                  text(row, category),
                  row.getLong(price))));
    }
  }

  private static final class OrderRows implements MapFunction<RowData, Fact> {
    private static final long serialVersionUID = 1L;

    private final int buckets;
    private final int orderId;
    private final int productId;
    private final int amount;
    private final int status;
    private final int orderedAt;
    private final int op;
    private final int sourceLsn;

    OrderRows(RowType type, int buckets) {
      this.buckets = buckets;
      orderId = index(type, "order_id");
      productId = index(type, "product_id");
      amount = index(type, "amount");
      status = index(type, "status");
      orderedAt = index(type, "ordered_at");
      op = index(type, "op");
      sourceLsn = index(type, "source_lsn");
    }

    @Override
    public Fact map(RowData row) {
      String order = text(row, orderId);
      return new Fact(
          text(row, productId),
          Skew.bucketOf(order, buckets),
          micros(row, orderedAt, "ordered_at"),
          null,
          new OrderChange(
              order,
              lsn(row, sourceLsn),
              OrderFacts.counts(text(row, op), text(row, status)),
              row.getLong(amount)));
    }
  }

  private static int index(RowType type, String name) {
    int index = type.getFieldIndex(name);
    if (index < 0) {
      throw new IllegalArgumentException("column not found: " + name + " in " + type);
    }
    return index;
  }

  private static String text(RowData row, int index) {
    return row.isNullAt(index) ? null : row.getString(index).toString();
  }

  private static long lsn(RowData row, int index) {
    if (row.isNullAt(index)) {
      throw new IllegalArgumentException("source_lsn is missing in a bronze CDC row");
    }
    return row.getLong(index);
  }

  /** ISO-8601 시각 문자열을 UTC 마이크로초로. */
  private static long micros(RowData row, int index, String column) {
    String value = text(row, index);
    try {
      Instant instant = OffsetDateTime.parse(value).toInstant();
      return Math.addExact(
          Math.multiplyExact(instant.getEpochSecond(), MICROS_PER_SECOND),
          instant.getNano() / NANOS_PER_MICRO);
    } catch (DateTimeParseException | NullPointerException e) {
      throw new IllegalArgumentException("cannot read " + column + ": " + value, e);
    }
  }
}
