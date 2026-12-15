package io.tidelake.streaming.serialization;

import org.apache.avro.generic.GenericRecord;

/** 메시지 값을 읽은 결과. 읽지 못한 것은 예외가 아니라 값으로 돌려준다. */
public sealed interface Decoded {
  record Event(GenericRecord value) implements Decoded {}

  /** 읽을 수 없다. detail은 사람이 읽을 사유다. */
  record Undecodable(String detail) implements Decoded {}
}
