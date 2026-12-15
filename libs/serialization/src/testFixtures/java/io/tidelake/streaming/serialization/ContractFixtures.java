package io.tidelake.streaming.serialization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** 고정한 contracts 커밋의 유효한 예시 메시지. 생산자·소비자 테스트의 공통 입력이다. */
public final class ContractFixtures {
  private static final ObjectMapper JSON = new ObjectMapper();

  private ContractFixtures() {}

  public static Schema schema() {
    return ContractSchemas.userBehaviorEvent();
  }

  /** 장바구니 담기 예시. 모든 필드에 값이 있다. */
  public static GenericRecord addToCart() {
    return example("add-to-cart.json");
  }

  /** 조회 예시. 수량이 null이다. */
  public static GenericRecord view() {
    return example("view.json");
  }

  public static List<GenericRecord> all() {
    return List.of(addToCart(), view());
  }

  /** 예시를 복사해 필드 하나를 바꾼다. */
  public static GenericRecord with(GenericRecord event, String field, Object value) {
    GenericRecord copy = new GenericData.Record((GenericData.Record) event, true);
    Schema type = valueSchema(event.getSchema().getField(field).schema());
    copy.put(
        field,
        value != null && type.getType() == Schema.Type.ENUM
            ? new GenericData.EnumSymbol(type, value.toString())
            : value);
    return copy;
  }

  private static GenericRecord example(String name) {
    String path = "/contracts/examples/commerce.behavior.v1/valid/" + name;
    try (InputStream in = ContractFixtures.class.getResourceAsStream(path)) {
      if (in == null) {
        throw new IllegalStateException("contract example not found: " + path);
      }
      return toRecord(schema(), JSON.readTree(in));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static GenericRecord toRecord(Schema schema, JsonNode json) {
    GenericRecord record = new GenericData.Record(schema);
    for (Schema.Field field : schema.getFields()) {
      record.put(field.name(), toValue(valueSchema(field.schema()), json.get(field.name())));
    }
    return record;
  }

  private static Schema valueSchema(Schema schema) {
    if (schema.getType() != Schema.Type.UNION) {
      return schema;
    }
    return schema.getTypes().stream()
        .filter(type -> type.getType() != Schema.Type.NULL)
        .findFirst()
        .orElseThrow();
  }

  private static Object toValue(Schema schema, JsonNode node) {
    if (node == null || node.isNull()) {
      return null;
    }
    return switch (schema.getType()) {
      case STRING -> node.asText();
      case ENUM -> new GenericData.EnumSymbol(schema, node.asText());
      case INT -> node.asInt();
      case LONG -> node.asLong();
      default -> throw new IllegalArgumentException("unsupported type: " + schema.getType());
    };
  }
}
