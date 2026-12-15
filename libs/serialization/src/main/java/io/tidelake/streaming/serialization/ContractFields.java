package io.tidelake.streaming.serialization;

import org.apache.avro.Schema;

/** 계약 스키마의 필드를 읽는 공통 규칙. null과의 union은 "없을 수 있는 값"으로 다룬다. */
public final class ContractFields {
  private ContractFields() {}

  public static boolean isNullable(Schema field) {
    return field.getType() == Schema.Type.UNION
        && field.getTypes().stream().anyMatch(type -> type.getType() == Schema.Type.NULL);
  }

  /** null을 뺀 실제 값의 타입. */
  public static Schema valueSchema(Schema field) {
    if (field.getType() != Schema.Type.UNION) {
      return field;
    }
    return field.getTypes().stream()
        .filter(type -> type.getType() != Schema.Type.NULL)
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("union without a value type: " + field));
  }
}
