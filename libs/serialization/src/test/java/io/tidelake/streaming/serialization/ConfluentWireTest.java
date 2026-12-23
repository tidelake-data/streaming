package io.tidelake.streaming.serialization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ConfluentWireTest {
  private static final Schema READER = ContractSchemas.userBehaviorEvent();
  private final SchemaSource schemas = new InMemorySchemas();

  private Decoded decode(byte[] value) throws IOException {
    return ConfluentWire.decode(value, READER, schemas);
  }

  private static String detail(Decoded decoded) {
    assertThat(decoded).isInstanceOf(Decoded.Undecodable.class);
    return ((Decoded.Undecodable) decoded).detail();
  }

  @Test
  void writesMagicByteSchemaIdThenAvroBinary() {
    byte[] bytes = ConfluentWire.encode(0x01020304, ContractFixtures.view());

    assertThat(Arrays.copyOf(bytes, 5)).containsExactly(0, 1, 2, 3, 4);
    assertThat(bytes.length).isGreaterThan(5);
  }

  @Test
  @DisplayName("[BRONZE-R1] 등록된 스키마로 쓴 메시지는 같은 값으로 읽힌다")
  void readsBackWhatWasWritten() throws IOException {
    GenericRecord event = ContractFixtures.addToCart();

    Decoded decoded = decode(ConfluentWire.encode(InMemorySchemas.BEHAVIOR_ID, event));

    assertThat(decoded).isEqualTo(new Decoded.Event(event));
  }

  @Test
  @DisplayName("[BRONZE-R6] 형식 표시가 없는 값은 읽을 수 없는 메시지다")
  void rejectsValueWithoutMagicByte() throws IOException {
    assertThat(detail(decode("not-avro-17".getBytes(StandardCharsets.UTF_8))))
        .contains("magic byte");
  }

  @Test
  @DisplayName("[BRONZE-R6] 비었거나 머리말보다 짧은 값은 읽을 수 없는 메시지다")
  void rejectsMissingOrTruncatedHeader() throws IOException {
    assertThat(detail(decode(null))).contains("empty");
    assertThat(detail(decode(new byte[0]))).contains("empty");
    assertThat(detail(decode(new byte[] {0, 0, 0}))).contains("header");
  }

  @Test
  @DisplayName("[BRONZE-R6] 등록되지 않은 스키마 번호를 가리키는 값은 읽을 수 없는 메시지다")
  void rejectsUnknownSchemaId() throws IOException {
    byte[] unknown = ConfluentWire.encode(77, ContractFixtures.view());
    byte[] negative = {0, -1, -1, -1, -1, 'x'};

    assertThat(detail(decode(unknown))).contains("schema id 77");
    assertThat(detail(decode(negative))).contains("schema id -1");
  }

  @Test
  @DisplayName("[BRONZE-R6] 스키마 번호는 맞지만 내용이 잘린 값은 읽을 수 없는 메시지다")
  void rejectsTruncatedPayload() throws IOException {
    byte[] whole = ConfluentWire.encode(InMemorySchemas.BEHAVIOR_ID, ContractFixtures.addToCart());

    assertThat(detail(decode(Arrays.copyOf(whole, whole.length - 8)))).contains("avro");
  }

  @Test
  @DisplayName("[BRONZE-R6] 다른 형식의 스키마로 쓴 값은 읽을 수 없는 메시지다")
  void rejectsPayloadWrittenWithAnIncompatibleSchema() throws IOException {
    GenericRecord quarantine = new GenericData.Record(ContractSchemas.quarantinedRecord());
    quarantine.put("source_topic", "t");
    quarantine.put("source_partition", 0);
    quarantine.put("source_offset", 0L);
    quarantine.put("source_timestamp", 0L);
    quarantine.put("reason", "X");
    quarantine.put("job", "j");

    Decoded decoded = decode(ConfluentWire.encode(InMemorySchemas.QUARANTINE_ID, quarantine));

    assertThat(detail(decoded)).contains("avro");
  }

  @Test
  @DisplayName("[BRONZE-R6] 레지스트리에 닿지 못한 것은 불량 메시지가 아니라 장애다(예외로 올린다)")
  void registryFailureIsNotAnUndecodableMessage() {
    byte[] value = ConfluentWire.encode(InMemorySchemas.UNREACHABLE_ID, ContractFixtures.view());

    assertThatThrownBy(() -> decode(value)).isInstanceOf(IOException.class);
  }

  @Test
  @DisplayName("[BRONZE-R8] 쓰는 쪽이 새 필드를 붙여 보내도 읽히고, 아는 필드의 값은 그대로다")
  void readsAMessageWithAFieldTheReaderDoesNotKnow() throws IOException {
    GenericRecord view = ContractFixtures.view();
    byte[] value =
        ConfluentWire.encode(
            InMemorySchemas.NEWER_BEHAVIOR_ID, NewerContract.of(view, "VIEW", "search"));

    Decoded decoded = decode(value);

    assertThat(decoded).isInstanceOf(Decoded.Event.class);
    GenericRecord read = ((Decoded.Event) decoded).value();
    assertThat(read.getSchema()).isEqualTo(READER);
    for (Schema.Field field : READER.getFields()) {
      assertThat(String.valueOf(read.get(field.name())))
          .as(field.name())
          .isEqualTo(String.valueOf(view.get(field.name())));
    }
  }

  @Test
  @DisplayName("[INGEST-R4] 쓰는 쪽의 새 event_type은 UNKNOWN으로 읽힌다")
  void readsNewerEnumSymbolAsUnknown() throws IOException {
    Schema newer =
        new Schema.Parser()
            .parse(
                READER
                    .toString()
                    .replace("\"REMOVE_FROM_CART\"", "\"REMOVE_FROM_CART\",\"PURCHASE\""));
    GenericRecord event = new GenericData.Record(newer);
    GenericRecord view = ContractFixtures.view();
    for (Schema.Field field : newer.getFields()) {
      event.put(field.name(), view.get(field.name()));
    }
    event.put(
        "event_type",
        new GenericData.EnumSymbol(newer.getField("event_type").schema(), "PURCHASE"));
    event.put("platform", new GenericData.EnumSymbol(newer.getField("platform").schema(), "WEB"));
    SchemaSource withNewer =
        new SchemaSource() {
          @Override
          public java.util.Optional<Schema> byId(int id) {
            return java.util.Optional.of(newer);
          }

          @Override
          public int idOf(String subject, Schema schema) {
            return 9;
          }
        };

    Decoded decoded = ConfluentWire.decode(ConfluentWire.encode(9, event), READER, withNewer);

    assertThat(decoded).isInstanceOf(Decoded.Event.class);
    assertThat(((Decoded.Event) decoded).value().get("event_type").toString()).isEqualTo("UNKNOWN");
  }
}
