package io.tidelake.streaming.bronzebehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Arrays;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RowDataConverterTest {
  @Test
  @DisplayName("[BRONZE-R1] 문자열, 수, 시각, null을 값의 변경 없이 Flink의 행으로 옮긴다")
  void keepsEveryValue() {
    Instant instant = Instant.parse("2026-12-15T00:00:01.500Z");

    RowData row = RowDataConverter.toRowData(Arrays.asList("VIEW", 2, 42L, instant, null));

    assertThat(row.getArity()).isEqualTo(5);
    assertThat(row.getString(0).toString()).isEqualTo("VIEW");
    assertThat(row.getInt(1)).isEqualTo(2);
    assertThat(row.getLong(2)).isEqualTo(42L);
    assertThat(row.getTimestamp(3, 6).toInstant()).isEqualTo(instant);
    assertThat(row.isNullAt(4)).isTrue();
  }
}
