package io.tidelake.streaming.goldbehavior.function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.goldbehavior.model.CategoryKey;
import io.tidelake.streaming.goldbehavior.model.CategorySum;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import io.tidelake.streaming.serialization.ContractTables;
import java.util.List;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class GoldRowsTest {
  @Test
  @DisplayName("[GOLD-R13] 행의 값은 받은 컬럼 순서대로 놓인다")
  void valuesFollowTheGivenColumnOrder() throws Exception {
    RowData row =
        GoldRows.counts(List.of("event_count", "platform", "window_start", "event_type"))
            .map(Tuple2.of(new CountKey(60_000L, "VIEW", "IOS"), 7L));

    assertThat(row.getLong(0)).isEqualTo(7L);
    assertThat(row.getString(1)).isEqualTo(StringData.fromString("IOS"));
    assertThat(row.getTimestamp(2, 6)).isEqualTo(TimestampData.fromEpochMillis(60_000L));
    assertThat(row.getString(3)).isEqualTo(StringData.fromString("VIEW"));
  }

  @Test
  @DisplayName("[ENRICH-R1] [ENRICHOPS-R1] 카테고리 행은 계약의 컬럼 순서대로 키, 합, 내보낸 시각을 넣는다")
  void categoryRowCarriesEveryContractColumn() throws Exception {
    List<String> columns =
        ContractTables.table(GoldSchema.CATEGORY_ACTIVITY).schema().getFields().stream()
            .map(field -> field.name())
            .toList();

    RowData row =
        GoldRows.categories(columns)
            .map(
                Tuple3.of(
                    new CategoryKey(60_000L, "BOOKS"),
                    new CategorySum(1, 2, 3, 4000, 7, -1, -30000),
                    123_456L));

    assertThat(row.getTimestamp(0, 3)).isEqualTo(TimestampData.fromEpochMillis(60_000L));
    assertThat(row.getString(1)).isEqualTo(StringData.fromString("BOOKS"));
    assertThat(
            List.of(
                row.getLong(2),
                row.getLong(3),
                row.getLong(4),
                row.getLong(5),
                row.getLong(6),
                row.getLong(7),
                row.getLong(8)))
        .containsExactly(1L, 2L, 3L, 4000L, 7L, -1L, -30000L);
    assertThat(row.getTimestamp(9, 3)).isEqualTo(TimestampData.fromEpochMillis(123_456L));
  }

  @Test
  @DisplayName("[GOLD-R3] 상품 행은 종류별 건수와 수량을 이름이 같은 컬럼에 넣는다")
  void productRowCarriesEveryValue() throws Exception {
    RowData row =
        GoldRows.products(
                List.of(
                    "window_start",
                    "product_id",
                    "view_count",
                    "click_count",
                    "add_to_cart_count",
                    "remove_from_cart_count",
                    "add_quantity",
                    "remove_quantity",
                    "event_count"))
            .map(Tuple2.of(new ProductKey(60_000L, "p"), new ProductSum(1, 2, 3, 4, 5, 6, 10)));

    assertThat(row.getString(1)).isEqualTo(StringData.fromString("p"));
    assertThat(List.of(row.getLong(2), row.getLong(3), row.getLong(4), row.getLong(5)))
        .containsExactly(1L, 2L, 3L, 4L);
    assertThat(List.of(row.getLong(6), row.getLong(7), row.getLong(8)))
        .containsExactly(5L, 6L, 10L);
  }

  @Test
  @DisplayName("[GOLD-R4] 세션 행에서 도달하지 않은 단계의 시각은 null이다")
  void sessionRowKeepsMissingStepsNull() throws Exception {
    RowData row =
        GoldRows.sessions(
                List.of(
                    "session_id",
                    "event_count",
                    "first_event_at",
                    "last_event_at",
                    "first_view_at",
                    "first_click_at",
                    "first_add_to_cart_at"))
            .map(Tuple2.of("s", new SessionSummary(2, 1_000L, 5_000L, 1_000L, null, null)));

    assertThat(row.getString(0)).isEqualTo(StringData.fromString("s"));
    assertThat(row.getLong(1)).isEqualTo(2L);
    assertThat(row.getTimestamp(2, 6)).isEqualTo(TimestampData.fromEpochMillis(1_000L));
    assertThat(row.getTimestamp(3, 6)).isEqualTo(TimestampData.fromEpochMillis(5_000L));
    assertThat(row.getTimestamp(4, 6)).isEqualTo(TimestampData.fromEpochMillis(1_000L));
    assertThat(row.isNullAt(5)).isTrue();
    assertThat(row.isNullAt(6)).isTrue();
  }

  @Test
  @DisplayName("[GOLD-R13] 넣을 값을 모르는 컬럼이 계약에 생기면 조용히 넘기지 않고 실패한다")
  void rejectsColumnsItHasNoValueFor() {
    assertThatThrownBy(() -> GoldRows.counts(List.of("window_start", "new_column")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("new_column");
    assertThatThrownBy(() -> GoldRows.products(List.of("new_column")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("new_column");
    assertThatThrownBy(() -> GoldRows.sessions(List.of("new_column")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("new_column");
  }
}
