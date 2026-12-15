package io.tidelake.streaming.serialization;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Optional;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/** 스키마 레지스트리의 전송 형식: 표시 바이트 0, 스키마 번호(4바이트), Avro 이진 값. */
public final class ConfluentWire {
  private static final byte MAGIC = 0;
  private static final int HEADER_BYTES = 1 + Integer.BYTES;

  private ConfluentWire() {}

  /** 값을 그 스키마의 등록 번호와 함께 쓴다. */
  public static byte[] encode(int schemaId, GenericRecord value) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(MAGIC);
    out.writeBytes(ByteBuffer.allocate(Integer.BYTES).putInt(schemaId).array());
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    try {
      new GenericDatumWriter<GenericRecord>(value.getSchema()).write(value, encoder);
      encoder.flush();
    } catch (IOException e) {
      // 메모리에 쓰므로 입출력 오류는 나지 않는다.
      throw new UncheckedIOException(e);
    }
    return out.toByteArray();
  }

  /**
   * 값을 쓴 쪽의 스키마로 읽어 reader 스키마의 레코드로 돌려준다.
   *
   * <p>형식이 틀렸거나 없는 스키마를 가리키는 값은 {@link Decoded.Undecodable}이다(BRONZE-R6). 레지스트리에 닿지 못한 것은 메시지의 잘못이
   * 아니므로 예외로 올린다. 그래야 장애 때 정상 메시지를 격리하지 않는다.
   */
  public static Decoded decode(byte[] value, Schema reader, SchemaSource schemas)
      throws IOException {
    if (value == null || value.length == 0) {
      return new Decoded.Undecodable("empty value");
    }
    if (value[0] != MAGIC) {
      return new Decoded.Undecodable("magic byte is " + value[0] + ", expected 0");
    }
    if (value.length < HEADER_BYTES) {
      return new Decoded.Undecodable("header is shorter than " + HEADER_BYTES + " bytes");
    }
    int schemaId = ByteBuffer.wrap(value, 1, Integer.BYTES).getInt();
    // 등록 번호는 1부터다. 그 밖의 값은 레지스트리에 묻지 않는다.
    Optional<Schema> writer = schemaId > 0 ? schemas.byId(schemaId) : Optional.empty();
    if (writer.isEmpty()) {
      return new Decoded.Undecodable("schema id " + schemaId + " is not registered");
    }
    return read(value, writer.get(), reader);
  }

  // Avro는 깨진 값을 만나면 종류가 일정하지 않은 런타임 예외를 던진다(범위 밖 색인, 음수 길이 등).
  // 여기는 메모리의 바이트만 읽으므로 어떤 예외든 "이 값은 읽을 수 없다"는 뜻이다.
  private static Decoded read(byte[] value, Schema writer, Schema reader) {
    try {
      GenericRecord record =
          new GenericDatumReader<GenericRecord>(writer, reader)
              .read(
                  null,
                  DecoderFactory.get()
                      .binaryDecoder(value, HEADER_BYTES, value.length - HEADER_BYTES, null));
      return new Decoded.Event(record);
    } catch (IOException | RuntimeException e) {
      return new Decoded.Undecodable("avro: " + e);
    }
  }
}
