package io.tidelake.streaming.goldbehavior.function;

import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.util.function.SerializableFunction;

/**
 * 키와 값을 gold 테이블의 행으로 옮긴다.
 *
 * <p>컬럼의 순서는 계약의 스키마에서 온 것을 받는다(GOLD-R13). 여기서는 컬럼 이름마다 어느 값을 넣을지만 정한다. 계약에 모르는 컬럼이 생기면 잡을 시작할 때
 * 실패한다.
 */
public final class GoldRows {
  private GoldRows() {}

  public static MapFunction<Tuple2<CountKey, Long>, RowData> counts(List<String> columns) {
    List<SerializableFunction<Tuple2<CountKey, Long>, Object>> values = new ArrayList<>();
    columns.forEach(column -> values.add(countValue(column)));
    return new ToRow<>(values);
  }

  public static MapFunction<Tuple2<ProductKey, ProductSum>, RowData> products(
      List<String> columns) {
    List<SerializableFunction<Tuple2<ProductKey, ProductSum>, Object>> values = new ArrayList<>();
    columns.forEach(column -> values.add(productValue(column)));
    return new ToRow<>(values);
  }

  public static MapFunction<Tuple2<String, SessionSummary>, RowData> sessions(
      List<String> columns) {
    List<SerializableFunction<Tuple2<String, SessionSummary>, Object>> values = new ArrayList<>();
    columns.forEach(column -> values.add(sessionValue(column)));
    return new ToRow<>(values);
  }

  /** 카테고리 행. 세 번째 값은 내보낸 시각이다(ENRICHOPS-R1). */
  public static MapFunction<Tuple3<CategoryKey, CategorySum, Long>, RowData> categories(
      List<String> columns) {
    List<SerializableFunction<Tuple3<CategoryKey, CategorySum, Long>, Object>> values =
        new ArrayList<>();
    columns.forEach(column -> values.add(categoryValue(column)));
    return new ToRow<>(values);
  }

  private static SerializableFunction<Tuple3<CategoryKey, CategorySum, Long>, Object> categoryValue(
      String column) {
    return switch (column) {
      case "window_start" -> row -> time(row.f0.windowStartMs());
      case "category" -> row -> text(row.f0.category());
      case "view_count" -> row -> row.f1.viewCount();
      case "click_count" -> row -> row.f1.clickCount();
      case "add_to_cart_count" -> row -> row.f1.addToCartCount();
      case "add_amount" -> row -> row.f1.addAmount();
      case "event_count" -> row -> row.f1.eventCount();
      case "order_count" -> row -> row.f1.orderCount();
      case "order_amount" -> row -> row.f1.orderAmount();
      case "emitted_at" -> row -> time(row.f2);
      default -> throw unknown(GoldSchema.CATEGORY_ACTIVITY, column);
    };
  }

  private static SerializableFunction<Tuple2<CountKey, Long>, Object> countValue(String column) {
    return switch (column) {
      case "window_start" -> row -> time(row.f0.windowStartMs());
      case "event_type" -> row -> text(row.f0.eventType());
      case "platform" -> row -> text(row.f0.platform());
      case "event_count" -> row -> row.f1;
      default -> throw unknown(GoldSchema.BEHAVIOR_COUNTS, column);
    };
  }

  private static SerializableFunction<Tuple2<ProductKey, ProductSum>, Object> productValue(
      String column) {
    return switch (column) {
      case "window_start" -> row -> time(row.f0.windowStartMs());
      case "product_id" -> row -> text(row.f0.productId());
      case "view_count" -> row -> row.f1.viewCount();
      case "click_count" -> row -> row.f1.clickCount();
      case "add_to_cart_count" -> row -> row.f1.addToCartCount();
      case "remove_from_cart_count" -> row -> row.f1.removeFromCartCount();
      case "add_quantity" -> row -> row.f1.addQuantity();
      case "remove_quantity" -> row -> row.f1.removeQuantity();
      case "event_count" -> row -> row.f1.eventCount();
      default -> throw unknown(GoldSchema.PRODUCT_ACTIVITY, column);
    };
  }

  private static SerializableFunction<Tuple2<String, SessionSummary>, Object> sessionValue(
      String column) {
    return switch (column) {
      case "session_id" -> row -> text(row.f0);
      case "event_count" -> row -> row.f1.eventCount();
      case "first_event_at" -> row -> time(row.f1.firstEventAtMs());
      case "last_event_at" -> row -> time(row.f1.lastEventAtMs());
      case "first_view_at" -> row -> time(row.f1.firstViewAtMs());
      case "first_click_at" -> row -> time(row.f1.firstClickAtMs());
      case "first_add_to_cart_at" -> row -> time(row.f1.firstAddToCartAtMs());
      default -> throw unknown(GoldSchema.SESSION_FUNNEL, column);
    };
  }

  private static IllegalArgumentException unknown(String table, String column) {
    return new IllegalArgumentException("no value for column " + column + " of " + table);
  }

  private static StringData text(String value) {
    return StringData.fromString(value);
  }

  private static TimestampData time(Long epochMs) {
    return epochMs == null ? null : TimestampData.fromEpochMillis(epochMs);
  }

  /** 컬럼 순서대로 값을 꺼내 행을 만든다. */
  private static final class ToRow<T> implements MapFunction<T, RowData> {
    private static final long serialVersionUID = 1L;

    private final ArrayList<SerializableFunction<T, Object>> values;

    ToRow(List<SerializableFunction<T, Object>> values) {
      this.values = new ArrayList<>(values);
    }

    @Override
    public RowData map(T value) {
      GenericRowData row = new GenericRowData(values.size());
      for (int i = 0; i < values.size(); i++) {
        row.setField(i, values.get(i).apply(value));
      }
      return row;
    }
  }
}
