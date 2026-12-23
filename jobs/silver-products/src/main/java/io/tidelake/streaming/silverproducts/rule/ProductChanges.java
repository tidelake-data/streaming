package io.tidelake.streaming.silverproducts.rule;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.generic.GenericRecord;

/** 변경 레코드를 읽는 규칙. 값만 다루고 입출력을 모른다. */
public final class ProductChanges {
  private static final String DELETE = "d";

  private ProductChanges() {}

  /**
   * 테이블 컬럼 순서의 값 목록. 문자열은 String, 시각은 Instant, 수는 Long이다.
   *
   * <p>위치 값이 없는 레코드는 0으로 둔다. 어떤 변경보다도 앞선 것으로 다뤄져, 위치가 있는 변경을 덮지 못한다.
   */
  public static List<Object> tableValues(GenericRecord change) {
    List<Object> values = new ArrayList<>();
    for (var field : ProductSchema.tableFields(change.getSchema())) {
      Object value = change.get(field.name());
      if (field.name().equals(ProductSchema.UPDATED_AT)) {
        values.add(OffsetDateTime.parse(value.toString()).toInstant());
      } else if (field.name().equals(ProductSchema.SOURCE_LSN)) {
        values.add(value == null ? Long.valueOf(0L) : value);
      } else {
        values.add(value instanceof CharSequence text ? text.toString() : value);
      }
    }
    return values;
  }

  /** 삭제면 그 키의 행을 지운다. 삽입, 수정, 처음 읽은 기존 행은 모두 그 키의 값을 고쳐 쓴다. */
  public static boolean isDelete(GenericRecord change) {
    Object op = change.get(ProductSchema.OP);
    return op != null && DELETE.contentEquals(op.toString());
  }

  /** 같은 키에서 앞서 반영한 위치보다 뒤이거나 같은 변경만 반영한다. 같은 것은 다시 온 같은 변경이다. */
  public static boolean supersedes(long lsn, Long applied) {
    return applied == null || lsn >= applied;
  }
}
