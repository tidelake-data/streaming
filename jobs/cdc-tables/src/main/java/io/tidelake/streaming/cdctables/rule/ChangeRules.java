package io.tidelake.streaming.cdctables.rule;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import java.util.Set;
import org.apache.avro.generic.GenericRecord;

/**
 * 해독한 변경 레코드가 bronze와 silver에 들어갈 수 있는지 판정한다(CDCOPS-R2). 값만 보고 입출력을 모른다.
 *
 * <p>사유는 먼저 걸리는 하나다. 순서는 종류, 위치, 시각이다. 종류를 모르면 행을 고칠지 지울지 정할 수 없고, 위치가 없으면 같은 키의 변경 사이의 순서를 정할 수
 * 없다(지금까지는 위치 0으로 반영해 순서를 판정할 수 없는 값이 silver에 들어갔다). 시각을 읽지 못하면 silver의 시각 컬럼을 채울 수 없다.
 */
public final class ChangeRules {
  public static final String UNKNOWN_OP = "UNKNOWN_OP";
  public static final String MISSING_POSITION = "MISSING_POSITION";
  public static final String INVALID_TIMESTAMP = "INVALID_TIMESTAMP";

  // 커넥터가 내는 종류: 삽입, 수정, 삭제, 처음 뜰 때 읽은 기존 행.
  private static final Set<String> OPS = Set.of("c", "u", "d", "r");

  private ChangeRules() {}

  /** 어긴 규칙의 사유 코드와 사람이 읽을 설명. */
  public record Violation(String reason, String detail) {}

  /** 어긴 규칙이 없으면 비어 있다. */
  public static Optional<Violation> check(CdcTable table, GenericRecord change) {
    Object op = change.get(CdcTable.OP);
    if (op == null || !OPS.contains(op.toString())) {
      return Optional.of(new Violation(UNKNOWN_OP, "op가 " + op + "다(c, u, d, r이 아니다)"));
    }
    if (change.get(CdcTable.SOURCE_LSN) == null) {
      return Optional.of(new Violation(MISSING_POSITION, CdcTable.SOURCE_LSN + "이 없다"));
    }
    for (String column : table.timestampColumns()) {
      Object value = change.get(column);
      // 비어 있는 값은 null을 허용하는 컬럼이다(허용하지 않으면 스키마가 null을 받지 않는다). silver에도 null로 둔다.
      if (value != null && !isIsoTimestamp(value.toString())) {
        return Optional.of(new Violation(INVALID_TIMESTAMP, column + "이 ISO-8601이 아니다: " + value));
      }
    }
    return Optional.empty();
  }

  // 커넥터는 UTC 오프셋을 붙인 ISO-8601로 내보낸다. 오프셋이 없는 값은 어느 시각인지 정할 수 없다.
  private static boolean isIsoTimestamp(String text) {
    try {
      OffsetDateTime.parse(text);
      return true;
    } catch (DateTimeParseException e) {
      return false;
    }
  }
}
