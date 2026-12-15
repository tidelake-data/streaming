package io.tidelake.streaming.bronzebehavior;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import org.apache.avro.Schema;

/** 빌드 때 고정한 contracts 커밋에서 받아 실은 행동 이벤트 스키마. */
public final class ContractSchema {
  private static final String RESOURCE = "/contracts/UserBehaviorEvent.avsc";

  private ContractSchema() {}

  public static Schema load() {
    try (InputStream in = ContractSchema.class.getResourceAsStream(RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException("contract schema not found on classpath: " + RESOURCE);
      }
      return new Schema.Parser().parse(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
