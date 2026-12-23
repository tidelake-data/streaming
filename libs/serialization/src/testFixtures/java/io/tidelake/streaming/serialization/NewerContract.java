package io.tidelake.streaming.serialization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * 잡이 가진 계약보다 새 버전의 행동 이벤트. 생산자가 먼저 올라간 상황을 만든다.
 *
 * <p>깨지지 않는 변경 둘을 더한다. 기본값이 있는 필드 하나와 {@code event_type}의 값 하나다.
 */
public final class NewerContract {
  public static final String ADDED_FIELD = "referrer";
  public static final String ADDED_EVENT_TYPE = "PURCHASE";

  private static final ObjectMapper JSON = new ObjectMapper();

  private NewerContract() {}

  public static Schema schema() {
    try {
      ObjectNode root = (ObjectNode) JSON.readTree(ContractSchemas.userBehaviorEvent().toString());
      ArrayNode fields = (ArrayNode) root.get("fields");
      for (JsonNode field : fields) {
        if (field.get("name").asText().equals("event_type")) {
          ((ArrayNode) field.get("type").get("symbols")).add(ADDED_EVENT_TYPE);
        }
      }
      ObjectNode added = fields.addObject();
      added.put("name", ADDED_FIELD);
      added.putArray("type").add("null").add("string");
      added.putNull("default");
      return new Schema.Parser().parse(JSON.writeValueAsString(root));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** 지금 계약의 예시를 새 계약의 레코드로 옮기고, 종류와 새 필드의 값을 넣는다. */
  public static GenericRecord of(GenericRecord event, String eventType, String referrer) {
    Schema newer = schema();
    GenericRecord copy = new GenericData.Record(newer);
    for (Schema.Field field : event.getSchema().getFields()) {
      copy.put(field.name(), event.get(field.name()));
    }
    copy.put("event_type", symbol(newer, "event_type", eventType));
    copy.put("platform", symbol(newer, "platform", event.get("platform").toString()));
    copy.put(ADDED_FIELD, referrer);
    return copy;
  }

  private static GenericData.EnumSymbol symbol(Schema schema, String field, String value) {
    return new GenericData.EnumSymbol(schema.getField(field).schema(), value);
  }
}
