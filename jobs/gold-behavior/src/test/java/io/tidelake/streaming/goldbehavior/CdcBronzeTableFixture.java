package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.connectors.ContractColumns;
import io.tidelake.streaming.serialization.ContractSources;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

/**
 * cdc-tables 잡이 쌓는 bronze.cdc_products, bronze.cdc_orders의 모양(계약의 변경 레코드 필드 + 커밋 시각 + Kafka 위치)과 그
 * 행을 테스트 입력으로 만든다.
 *
 * <p>잡끼리는 서로 참조하지 않으므로 cdc-tables의 코드를 쓰지 않고 계약(sources.toml)과 같이 쓰는 컬럼 규칙({@link
 * ContractColumns})으로 만든다. bronze CDC 테이블의 컬럼이 바뀌면 이 픽스처도 같이 본다. 시각 컬럼은 커넥터가 내보내는 ISO-8601
 * 문자열(마이크로초)이다.
 */
public final class CdcBronzeTableFixture {
  public static final String PRODUCTS = "commerce.public.products";
  public static final String ORDERS = "commerce.public.orders";
  private static final DateTimeFormatter ISO_MICROS =
      DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC);
  private static final AtomicLong OFFSET = new AtomicLong();

  private CdcBronzeTableFixture() {}

  /** 상품 변경 레코드 하나. op는 c, u, d, r이다. */
  public record ProductChange(
      String productId, String category, long price, Instant updatedAt, long lsn, String op) {}

  /** 주문 변경 레코드 하나. */
  public record OrderChange(
      String orderId,
      String productId,
      long amount,
      String status,
      Instant orderedAt,
      long lsn,
      String op) {}

  public static ProductChange product(
      String productId, String category, long price, Instant updatedAt, long lsn) {
    return new ProductChange(productId, category, price, updatedAt, lsn, "u");
  }

  public static ProductChange productDeleted(
      String productId, String category, long price, Instant updatedAt, long lsn) {
    return new ProductChange(productId, category, price, updatedAt, lsn, "d");
  }

  public static OrderChange order(
      String orderId, String productId, long amount, String status, Instant orderedAt, long lsn) {
    return new OrderChange(orderId, productId, amount, status, orderedAt, lsn, "u");
  }

  public static OrderChange orderDeleted(
      String orderId, String productId, long amount, Instant orderedAt, long lsn) {
    return new OrderChange(orderId, productId, amount, "CREATED", orderedAt, lsn, "d");
  }

  public static Schema schema(String source) {
    List<Types.NestedField> columns =
        new ArrayList<>(ContractColumns.of(ContractSources.source(source).schema()));
    int next = columns.size() + 1;
    columns.add(
        Types.NestedField.optional(next, "source_committed_at", Types.TimestampType.withZone()));
    columns.add(
        Types.NestedField.required(
            next + 1, ContractColumns.KAFKA_PARTITION, Types.IntegerType.get()));
    columns.add(
        Types.NestedField.required(next + 2, ContractColumns.KAFKA_OFFSET, Types.LongType.get()));
    columns.add(
        Types.NestedField.required(
            next + 3, ContractColumns.KAFKA_TIMESTAMP, Types.TimestampType.withZone()));
    return new Schema(columns);
  }

  /** 주어진 변경을 담은 CDC 입력. 미니 클러스터 테스트의 가짜 source다(워터마크는 끝날 때만 낸다). */
  public static GoldBehaviorTopology.Cdc streams(
      StreamExecutionEnvironment env, List<ProductChange> products, List<OrderChange> orders) {
    RowType productsType = rowType(PRODUCTS);
    RowType ordersType = rowType(ORDERS);
    return new GoldBehaviorTopology.Cdc(
        rows(env, products.stream().map(CdcBronzeTableFixture::row).toList(), productsType),
        productsType,
        rows(env, orders.stream().map(CdcBronzeTableFixture::row).toList(), ordersType),
        ordersType);
  }

  /** 행들의 입력. Flink의 fromData는 빈 목록을 받지 않아, 비었으면 행 하나를 만들어 걸러 낸다. */
  private static DataStream<RowData> rows(
      StreamExecutionEnvironment env, List<RowData> rows, RowType type) {
    if (!rows.isEmpty()) {
      return env.fromData(rows, InternalTypeInfo.of(type));
    }
    return env.fromData(
            List.<RowData>of(new GenericRowData(type.getFieldCount())), InternalTypeInfo.of(type))
        .filter(row -> false)
        .returns(InternalTypeInfo.of(type));
  }

  /** 변경이 없는 CDC 입력. 카테고리 갈래를 보지 않는 테스트가 쓴다. */
  public static GoldBehaviorTopology.Cdc empty(StreamExecutionEnvironment env) {
    return streams(env, List.of(), List.of());
  }

  public static RowType rowType(String source) {
    return FlinkSchemaUtil.convert(schema(source));
  }

  /** 그 상품 변경이 bronze.cdc_products에 쌓인 행. */
  public static RowData row(ProductChange change) {
    Map<String, Object> values = new HashMap<>();
    values.put("product_id", change.productId());
    values.put("name", "name of " + change.productId());
    values.put("category", change.category());
    values.put("price", change.price());
    values.put("status", "ON_SALE");
    values.put("updated_at", ISO_MICROS.format(change.updatedAt()));
    return row(PRODUCTS, values, change.op(), change.lsn(), change.updatedAt());
  }

  /** 그 주문 변경이 bronze.cdc_orders에 쌓인 행. */
  public static RowData row(OrderChange change) {
    Map<String, Object> values = new HashMap<>();
    values.put("order_id", change.orderId());
    values.put("customer_id", "customer-1");
    values.put("product_id", change.productId());
    values.put("quantity", 1L);
    values.put("amount", change.amount());
    values.put("status", change.status());
    values.put("ordered_at", ISO_MICROS.format(change.orderedAt()));
    values.put("updated_at", ISO_MICROS.format(change.orderedAt()));
    return row(ORDERS, values, change.op(), change.lsn(), change.orderedAt());
  }

  private static RowData row(
      String source, Map<String, Object> values, String op, long lsn, Instant committedAt) {
    values.put("op", op);
    values.put("source_lsn", lsn);
    values.put("source_ts_ms", committedAt.toEpochMilli());
    values.put("source_committed_at", TimestampData.fromInstant(committedAt));
    values.put(ContractColumns.KAFKA_PARTITION, 0);
    values.put(ContractColumns.KAFKA_OFFSET, OFFSET.getAndIncrement());
    values.put(ContractColumns.KAFKA_TIMESTAMP, TimestampData.fromInstant(committedAt));
    List<String> columns = rowType(source).getFieldNames();
    GenericRowData row = new GenericRowData(columns.size());
    for (int i = 0; i < columns.size(); i++) {
      if (!values.containsKey(columns.get(i))) {
        throw new IllegalArgumentException("no test value for bronze column: " + columns.get(i));
      }
      Object value = values.get(columns.get(i));
      row.setField(i, value instanceof String text ? StringData.fromString(text) : value);
    }
    return row;
  }
}
