package io.tidelake.streaming.cdctables;

import io.tidelake.streaming.cdctables.rule.CdcTable;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractSources;
import io.tidelake.streaming.serialization.InMemorySchemas;
import java.time.Instant;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.table.data.RowData;

/** 테스트 입력을 만드는 함수. 테스트는 달라지는 값(키, 종류, 위치, 금액)만 넘긴다. */
public final class Changes {
  public static final String UPDATED_AT = "2026-12-23T03:00:00.123456Z";
  public static final String ORDERED_AT = "2026-12-23T02:00:00Z";
  public static final long COMMITTED_MS = 1_798_167_600_000L;
  public static final Instant KAFKA_TIME = Instant.parse("2026-12-23T03:00:01.500Z");

  /** 계약에서 읽은 테이블. 상품은 수 컬럼이 price, 주문은 amount다. */
  public static final CdcTable PRODUCTS =
      CdcTable.of(ContractSources.source("commerce.public.products"));

  public static final CdcTable ORDERS =
      CdcTable.of(ContractSources.source("commerce.public.orders"));

  private Changes() {}

  public static GenericRecord product(String productId, String op, Long lsn, long price) {
    GenericRecord record = new GenericData.Record(PRODUCTS.contract());
    record.put("product_id", productId);
    record.put("name", "name of " + productId);
    record.put("category", "books");
    record.put("price", price);
    record.put("status", "ON_SALE");
    record.put("updated_at", UPDATED_AT);
    return withMetadata(record, op, lsn);
  }

  public static GenericRecord order(String orderId, String op, Long lsn, long amount) {
    GenericRecord record = new GenericData.Record(ORDERS.contract());
    record.put("order_id", orderId);
    record.put("customer_id", "customer-1");
    record.put("product_id", "product-1");
    record.put("quantity", 2L);
    record.put("amount", amount);
    record.put("status", "PAID");
    record.put("ordered_at", ORDERED_AT);
    record.put("updated_at", UPDATED_AT);
    return withMetadata(record, op, lsn);
  }

  private static GenericRecord withMetadata(GenericRecord record, String op, Long lsn) {
    record.put("op", op);
    record.put("source_lsn", lsn);
    record.put("source_ts_ms", COMMITTED_MS);
    return record;
  }

  /** 커넥터가 토픽에 쓴 것과 같은 바이트. */
  public static byte[] wire(GenericRecord change) {
    int id =
        change.getSchema().getName().equals("OrderChange")
            ? InMemorySchemas.ORDER_CHANGE_ID
            : InMemorySchemas.PRODUCT_CHANGE_ID;
    return ConfluentWire.encode(id, change);
  }

  /** source가 내보내는 것과 같은, 아직 읽지 않은 메시지. */
  public static RowData message(GenericRecord change, int partition, long offset) {
    return RawMessage.toRow(null, wire(change), partition, offset, KAFKA_TIME);
  }
}
