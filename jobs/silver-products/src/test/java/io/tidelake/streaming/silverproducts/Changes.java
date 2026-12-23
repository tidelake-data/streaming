package io.tidelake.streaming.silverproducts;

import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.InMemorySchemas;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** 테스트 입력을 만드는 함수. 테스트는 달라지는 값(상품, 종류, 위치, 가격)만 넘긴다. */
public final class Changes {
  public static final String UPDATED_AT = "2026-12-23T03:00:00.123456Z";

  private Changes() {}

  public static GenericRecord change(String productId, String op, Long lsn, long price) {
    GenericRecord record = new GenericData.Record(ContractSchemas.productChange());
    record.put("product_id", productId);
    record.put("name", "name of " + productId);
    record.put("category", "books");
    record.put("price", price);
    record.put("status", "ON_SALE");
    record.put("updated_at", UPDATED_AT);
    record.put("op", op);
    record.put("source_lsn", lsn);
    record.put("source_ts_ms", 1_798_167_600_000L);
    return record;
  }

  /** 커넥터가 토픽에 쓴 것과 같은 바이트. */
  public static byte[] wire(GenericRecord change) {
    return ConfluentWire.encode(InMemorySchemas.PRODUCT_CHANGE_ID, change);
  }
}
