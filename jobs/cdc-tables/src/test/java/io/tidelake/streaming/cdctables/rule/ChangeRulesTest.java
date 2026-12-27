package io.tidelake.streaming.cdctables.rule;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.cdctables.Changes;
import java.util.Optional;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ChangeRulesTest {
  private static Optional<ChangeRules.Violation> check(CdcTable table, GenericRecord change) {
    return ChangeRules.check(table, change);
  }

  @Test
  @DisplayName("[CDCOPS-R2] 종류가 c, u, d, r이고 위치와 시각이 바른 변경은 통과한다")
  void validChangesPass() {
    for (String op : new String[] {"c", "u", "d", "r"}) {
      assertThat(check(Changes.ORDERS, Changes.order("o1", op, 10L, 1L))).isEmpty();
    }
    GenericRecord utf8 = Changes.product("p1", "u", 10L, 1L);
    // 레지스트리에서 읽은 문자열은 Avro의 Utf8로 온다.
    utf8.put("op", new Utf8("u"));
    utf8.put("updated_at", new Utf8("2026-12-23T03:00:00+09:00"));
    assertThat(check(Changes.PRODUCTS, utf8)).isEmpty();
  }

  @Test
  @DisplayName("[CDCOPS-R2] 종류가 없거나 c, u, d, r이 아니면 UNKNOWN_OP다")
  void unknownOrMissingOpIsUnknownOp() {
    for (String op : new String[] {null, "x", "", "C", "insert"}) {
      Optional<ChangeRules.Violation> violation =
          check(Changes.PRODUCTS, Changes.product("p1", op, 10L, 1L));

      assertThat(violation).map(ChangeRules.Violation::reason).hasValue(ChangeRules.UNKNOWN_OP);
    }
    assertThat(check(Changes.PRODUCTS, Changes.product("p1", "x", 10L, 1L)))
        .map(ChangeRules.Violation::detail)
        .hasValueSatisfying(detail -> assertThat(detail).contains("x"));
  }

  @Test
  @DisplayName("[CDCOPS-R2] 위치(source_lsn)가 없으면 MISSING_POSITION이다")
  void missingPositionIsMissingPosition() {
    Optional<ChangeRules.Violation> violation =
        check(Changes.ORDERS, Changes.order("o1", "r", null, 1L));

    assertThat(violation).map(ChangeRules.Violation::reason).hasValue(ChangeRules.MISSING_POSITION);
    assertThat(violation)
        .map(ChangeRules.Violation::detail)
        .hasValueSatisfying(detail -> assertThat(detail).contains("source_lsn"));
  }

  @Test
  @DisplayName("[CDCOPS-R2] 원천 타입이 timestamptz인 필드가 ISO-8601이 아니면 INVALID_TIMESTAMP다")
  void notIsoTimestampIsInvalidTimestamp() {
    for (String text :
        new String[] {
          "yesterday", "", "2026-12-23 03:00:00", "2026-12-23T03:00:00", "1798167600"
        }) {
      GenericRecord change = Changes.order("o1", "u", 10L, 1L);
      change.put("ordered_at", text);

      Optional<ChangeRules.Violation> violation = check(Changes.ORDERS, change);

      assertThat(violation)
          .map(ChangeRules.Violation::reason)
          .hasValue(ChangeRules.INVALID_TIMESTAMP);
      assertThat(violation)
          .map(ChangeRules.Violation::detail)
          .hasValueSatisfying(detail -> assertThat(detail).contains("ordered_at"));
    }
  }

  @Test
  @DisplayName("[CDCOPS-R2] 사유는 먼저 걸리는 하나다: UNKNOWN_OP, MISSING_POSITION, INVALID_TIMESTAMP 순")
  void firstViolatedRuleWins() {
    GenericRecord all = Changes.product("p1", "x", null, 1L);
    all.put("updated_at", "yesterday");
    GenericRecord positionAndTime = Changes.product("p1", "u", null, 1L);
    positionAndTime.put("updated_at", "yesterday");

    assertThat(check(Changes.PRODUCTS, all))
        .map(ChangeRules.Violation::reason)
        .hasValue(ChangeRules.UNKNOWN_OP);
    assertThat(check(Changes.PRODUCTS, positionAndTime))
        .map(ChangeRules.Violation::reason)
        .hasValue(ChangeRules.MISSING_POSITION);
  }

  @Test
  @DisplayName("[CDCOPS-R7] null을 허용하는 시각 필드가 비어 있으면 위반이 아니다")
  void emptyNullableTimestampPasses() {
    GenericRecord change = Changes.order("o1", "u", 10L, 1L);
    change.put("ordered_at", null);

    assertThat(check(Changes.ORDERS, change)).isEmpty();
  }
}
