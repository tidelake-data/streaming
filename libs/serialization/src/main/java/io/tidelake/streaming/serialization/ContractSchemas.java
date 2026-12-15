package io.tidelake.streaming.serialization;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import org.apache.avro.Schema;

/** 빌드 때 고정한 contracts 커밋에서 받아 실은 스키마. */
public final class ContractSchemas {
  private static final String BEHAVIOR = "/contracts/schemas/avro/commerce/behavior/";

  private ContractSchemas() {}

  /** 행동 이벤트(토픽 commerce.behavior.v1). */
  public static Schema userBehaviorEvent() {
    return load(BEHAVIOR + "UserBehaviorEvent.avsc");
  }

  /** 격리 레코드(토픽 commerce.behavior.dlq.v1, INGEST-R12). */
  public static Schema quarantinedRecord() {
    return load(BEHAVIOR + "QuarantinedRecord.avsc");
  }

  private static Schema load(String resource) {
    try (InputStream in = ContractSchemas.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("contract schema not found on classpath: " + resource);
      }
      return new Schema.Parser().parse(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
