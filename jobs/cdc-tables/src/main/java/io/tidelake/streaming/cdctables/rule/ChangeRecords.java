package io.tidelake.streaming.cdctables.rule;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

/** 변경 레코드를 읽는 규칙. 값만 다루고 입출력을 모른다. */
public final class ChangeRecords {
  private static final String DELETE = "d";

  private ChangeRecords() {}

  /**
   * bronze 컬럼 순서의 값 목록(BRONZE-R10). 계약의 필드는 값을 바꾸지 않고 옮긴다. 문자열은 String, 수는 Long, 없는 값은 null이다.
   *
   * <p>끝에 커밋 시각(없으면 null)과 Kafka의 파티션, 오프셋, 기록 시각을 붙인다. 순서는 {@link CdcTable#bronzeSchema}의 컬럼과 같다.
   */
  public static List<Object> bronzeValues(
      GenericRecord change, int partition, long offset, Instant recordedAt) {
    List<Object> values = new ArrayList<>();
    for (Schema.Field field : change.getSchema().getFields()) {
      values.add(plain(change.get(field.pos())));
    }
    Object committed = change.get(CdcTable.SOURCE_TS_MS);
    values.add(committed == null ? null : Instant.ofEpochMilli((Long) committed));
    values.add(partition);
    values.add(offset);
    values.add(recordedAt);
    return Collections.unmodifiableList(values);
  }

  /**
   * silver 컬럼 순서의 값 목록(CDC-R7). 문자열은 String, 원천이 시각인 컬럼은 Instant, 수는 Long이다.
   *
   * <p>위치 값이 없는 레코드는 0으로 둔다. 어떤 변경보다도 앞선 것으로 다뤄져, 위치가 있는 변경을 덮지 못한다.
   */
  public static List<Object> silverValues(CdcTable table, GenericRecord change) {
    List<Object> values = new ArrayList<>();
    for (Schema.Field field : CdcTable.silverFields(change.getSchema())) {
      Object value = change.get(field.name());
      if (table.timestampColumns().contains(field.name())) {
        values.add(OffsetDateTime.parse(value.toString()).toInstant());
      } else if (field.name().equals(CdcTable.SOURCE_LSN)) {
        values.add(value == null ? Long.valueOf(0L) : value);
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

  // Avro는 문자열을 Utf8로 준다. 글자는 그대로 두고 형식만 맞춘다.
  private static Object plain(Object value) {
    return value instanceof CharSequence text ? text.toString() : value;
  }
}
