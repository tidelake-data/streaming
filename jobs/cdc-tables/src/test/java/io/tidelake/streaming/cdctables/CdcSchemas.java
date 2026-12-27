package io.tidelake.streaming.cdctables;

import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.InMemorySchemas;
import io.tidelake.streaming.serialization.SchemaSource;
import io.tidelake.streaming.serialization.SchemaSourceFactory;
import java.io.IOException;
import java.util.Optional;
import org.apache.avro.Schema;

/**
 * 이 잡의 테스트가 쓰는 가짜 레지스트리. {@link InMemorySchemas}의 번호를 그대로 쓰고, 격리 레코드 스키마가 변경 레코드의 격리 토픽 주제에도 같은 번호로
 * 등록돼 있다고 본다. 계약에 컬럼이 더해진 상품 변경 레코드({@link NewerSources})는 {@link #NEWER_PRODUCT_CHANGE_ID}번이다.
 */
public final class CdcSchemas implements SchemaSource {
  public static final String DLQ_TOPIC = "commerce.cdc.dlq.v1";
  public static final int NEWER_PRODUCT_CHANGE_ID = 40;

  private final InMemorySchemas shared = new InMemorySchemas();

  public static SchemaSourceFactory factory() {
    return CdcSchemas::new;
  }

  @Override
  public Optional<Schema> byId(int id) throws IOException {
    if (id == NEWER_PRODUCT_CHANGE_ID) {
      return Optional.of(NewerSources.products().schema());
    }
    return shared.byId(id);
  }

  @Override
  public int idOf(String subject, Schema schema) throws IOException {
    if (subject.equals(DLQ_TOPIC + "-value")
        && schema.equals(ContractSchemas.quarantinedRecord())) {
      return InMemorySchemas.QUARANTINE_ID;
    }
    return shared.idOf(subject, schema);
  }
}
