package io.tidelake.streaming.cdctables.rule;

import io.tidelake.streaming.connectors.ContractColumns;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

/**
 * 변경 레코드를 읽는 규칙. 값만 다루고 입출력을 모른다.
 *
 * <p>값 목록의 순서는 계약이 아니라 테이블의 컬럼 순서(이름)를 따른다. 계약에 컬럼이 더해지면 잡이 시작할 때 테이블의 끝에 그 컬럼을 더하므로(CDCOPS-R7),
 * 계약의 필드 순서와 테이블의 컬럼 순서가 달라질 수 있다.
 */
public final class ChangeRecords {
  private static final String DELETE = "d";

  private ChangeRecords() {}

  /**
   * bronze 컬럼 순서의 값 목록(BRONZE-R10). 계약의 필드는 값을 바꾸지 않고 옮긴다. 문자열은 String, 수는 Long, 없는 값은 null이다.
   *
   * <p>커밋 시각(없으면 null)과 Kafka의 파티션, 오프셋, 기록 시각은 {@link CdcTable#bronzeSchema}가 붙인 컬럼에 넣는다. 레코드에 없는
   * 컬럼(테이블이 잡의 계약보다 새 경우)은 null이다.
   *
   * @param columns bronze 테이블의 컬럼 이름. 순서대로 값을 낸다
   */
  public static List<Object> bronzeValues(
      List<String> columns, GenericRecord change, int partition, long offset, Instant recordedAt) {
    List<Object> values = new ArrayList<>();
    for (String column : columns) {
      values.add(
          switch (column) {
            case CdcTable.SOURCE_COMMITTED_AT -> committedAt(change);
            case ContractColumns.KAFKA_PARTITION -> partition;
            case ContractColumns.KAFKA_OFFSET -> offset;
            case ContractColumns.KAFKA_TIMESTAMP -> recordedAt;
            default -> plain(field(change, column));
          });
    }
    return Collections.unmodifiableList(values);
  }

  /**
   * silver 컬럼 순서의 값 목록(CDC-R7). 문자열은 String, 원천이 시각인 컬럼은 Instant, 수는 Long이다. 비어 있는 값과 레코드에 없는 컬럼은
   * null이다.
   *
   * <p>규칙({@link ChangeRules})을 통과한 레코드만 받는다. 위치 값은 있고 시각은 ISO-8601이다.
   *
   * @param columns silver 테이블의 컬럼 이름. 순서대로 값을 낸다
   */
  public static List<Object> silverValues(
      CdcTable table, List<String> columns, GenericRecord change) {
    List<Object> values = new ArrayList<>();
    for (String column : columns) {
      Object value = field(change, column);
      if (value != null && table.timestampColumns().contains(column)) {
        values.add(OffsetDateTime.parse(value.toString()).toInstant());
      } else {
        values.add(plain(value));
      }
    }
    return Collections.unmodifiableList(values);
  }

  /** 삭제면 그 키의 행을 지운다. 삽입, 수정, 처음 읽은 기존 행은 모두 그 키의 값을 고쳐 쓴다. */
  public static boolean isDelete(GenericRecord change) {
    Object op = change.get(CdcTable.OP);
    return op != null && DELETE.contentEquals(op.toString());
  }

  /** 같은 키에서 앞서 반영한 위치보다 뒤이거나 같은 변경만 반영한다. 같은 것은 다시 온 같은 변경이다. */
  public static boolean supersedes(long lsn, Long applied) {
    return applied == null || lsn >= applied;
  }

  private static Instant committedAt(GenericRecord change) {
    Object committed = change.get(CdcTable.SOURCE_TS_MS);
    return committed == null ? null : Instant.ofEpochMilli((Long) committed);
  }

  private static Object field(GenericRecord change, String name) {
    Schema.Field field = change.getSchema().getField(name);
    return field == null ? null : change.get(field.pos());
  }

  // Avro는 문자열을 Utf8로 준다. 글자는 그대로 두고 형식만 맞춘다.
  private static Object plain(Object value) {
    return value instanceof CharSequence text ? text.toString() : value;
  }
}
