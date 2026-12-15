package io.tidelake.streaming.serialization;

import java.io.IOException;
import java.util.Optional;
import org.apache.avro.Schema;

/** 스키마 레지스트리에서 읽기만 한다. 등록은 contracts의 도구만 한다(INGEST-R7). */
public interface SchemaSource {
  /** 그 번호로 등록된 스키마. 없는 번호면 비어 있다. 레지스트리에 닿지 못하면 예외다. */
  Optional<Schema> byId(int id) throws IOException;

  /** 주제에 등록된 이 스키마의 번호. 등록돼 있지 않으면 예외다. */
  int idOf(String subject, Schema schema) throws IOException;
}
