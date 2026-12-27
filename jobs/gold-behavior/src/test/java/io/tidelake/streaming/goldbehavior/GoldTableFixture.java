package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.connectors.IcebergTables;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.rule.BehaviorCounts;
import io.tidelake.streaming.goldbehavior.rule.GoldSchema;
import io.tidelake.streaming.goldbehavior.rule.ProductActivity;
import io.tidelake.streaming.goldbehavior.rule.SessionFunnels;
import io.tidelake.streaming.serialization.ContractTables;
import java.nio.file.Path;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;

/**
 * 로컬 파일 카탈로그의 gold 세 테이블: 만들기, 읽기, 이벤트에서 직접 계산한 기대 행.
 *
 * <p>행은 컬럼 순서의 값 목록이고 시각은 UTC 밀리초다. 목록은 글자 순으로 정렬해 돌려준다.
 */
final class GoldTableFixture {
  static final List<String> TABLES =
      List.of(GoldSchema.BEHAVIOR_COUNTS, GoldSchema.PRODUCT_ACTIVITY, GoldSchema.SESSION_FUNNEL);

  private GoldTableFixture() {}

  /** gold 네 테이블을 만들고 적재 대상을 돌려준다. ClickHouse 자리는 받은 행을 모으는 sink다. */
  static GoldBehaviorTopology.Targets create(Path warehouse) throws Exception {
    return new GoldBehaviorTopology.Targets(
        target(warehouse, GoldSchema.BEHAVIOR_COUNTS),
        target(warehouse, GoldSchema.PRODUCT_ACTIVITY),
        target(warehouse, GoldSchema.SESSION_FUNNEL),
        target(warehouse, GoldSchema.CATEGORY_ACTIVITY));
  }

  private static GoldBehaviorTopology.Target target(Path warehouse, String name) throws Exception {
    ContractTables.Table contract = ContractTables.table(name);
    Schema schema = GoldSchema.tableSchema(contract);
    try (HadoopCatalog catalog = catalog(warehouse)) {
      TableIdentifier id = identifier(contract);
      IcebergTables.ensure(catalog, id, schema, GoldSchema.partitionSpec(schema));
      RowType rowType = FlinkSchemaUtil.convert(schema);
      return new GoldBehaviorTopology.Target(
          rowType,
          TableLoader.fromHadoopTable(catalog.loadTable(id).location()),
          new CollectingRowSink(name, rowType));
    }
  }

  private static HadoopCatalog catalog(Path warehouse) {
    return new HadoopCatalog(new Configuration(), warehouse.toUri().toString());
  }

  private static TableIdentifier identifier(ContractTables.Table contract) {
    return TableIdentifier.of(contract.namespace(), contract.shortName());
  }

  /** 세 테이블을 조회한 결과. 고쳐 쓴 키도 조회에는 최신 행 하나만 나와야 한다. */
  static Map<String, List<List<Object>>> read(Path warehouse) throws Exception {
    Map<String, List<List<Object>>> tables = new LinkedHashMap<>();
    for (String name : TABLES) {
      tables.put(name, sorted(readTable(warehouse, name)));
    }
    return tables;
  }

  /** 테이블 하나의 행. 시각은 UTC 밀리초다. */
  static List<List<Object>> readTable(Path warehouse, String name) throws Exception {
    try (HadoopCatalog catalog = catalog(warehouse)) {
      Table table = catalog.loadTable(identifier(ContractTables.table(name)));
      List<List<Object>> rows = new ArrayList<>();
      try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
        for (Record record : records) {
          List<Object> values = new ArrayList<>();
          // 삭제 파일이 있는 테이블은 레코드 끝에 내부 위치 컬럼이 붙어 나온다. 테이블의 컬럼만 읽는다.
          for (int i = 0; i < table.schema().columns().size(); i++) {
            values.add(
                record.get(i) instanceof OffsetDateTime time
                    ? time.toInstant().toEpochMilli()
                    : record.get(i));
          }
          rows.add(values);
        }
      }
      return rows;
    }
  }

  /** 이벤트에서 직접 계산한 세 테이블의 기대 행. 집계 규칙(rule)만 쓰고 연산자는 거치지 않는다. */
  static Map<String, List<List<Object>>> expected(List<BehaviorEvent> events, Duration window) {
    Map<CountKey, Long> counts = new HashMap<>();
    Map<ProductKey, ProductSum> products = new HashMap<>();
    Map<String, SessionSummary> sessions = new HashMap<>();
    for (BehaviorEvent event : events) {
      counts.merge(BehaviorCounts.key(event, window), 1L, Long::sum);
      if (ProductActivity.hasProduct(event)) {
        products.merge(
            ProductActivity.key(event, window), ProductActivity.of(event), ProductActivity::merge);
      }
      sessions.merge(event.sessionId(), SessionFunnels.of(event), SessionFunnels::merge);
    }
    List<List<Object>> countRows = new ArrayList<>();
    counts.forEach((key, count) ->
        countRows.add(row(key.windowStartMs(), key.eventType(), key.platform(), count)));
    List<List<Object>> productRows = new ArrayList<>();
    products.forEach((key, sum) ->
        productRows.add(
            row(
                key.windowStartMs(),
                key.productId(),
                sum.viewCount(),
                sum.clickCount(),
                sum.addToCartCount(),
                sum.removeFromCartCount(),
                sum.addQuantity(),
                sum.removeQuantity(),
                sum.eventCount())));
    List<List<Object>> sessionRows = new ArrayList<>();
    sessions.forEach((session, summary) ->
        sessionRows.add(
            row(
                session,
                summary.eventCount(),
                summary.firstEventAtMs(),
                summary.lastEventAtMs(),
                summary.firstViewAtMs(),
                summary.firstClickAtMs(),
                summary.firstAddToCartAtMs())));
    Map<String, List<List<Object>>> tables = new LinkedHashMap<>();
    tables.put(GoldSchema.BEHAVIOR_COUNTS, sorted(countRows));
    tables.put(GoldSchema.PRODUCT_ACTIVITY, sorted(productRows));
    tables.put(GoldSchema.SESSION_FUNNEL, sorted(sessionRows));
    return tables;
  }

  /** ClickHouse 자리의 sink가 받은 행 가운데 키마다 event_count가 가장 큰 행(ReplacingMergeTree가 남기는 행). */
  static Map<String, List<List<Object>>> latestReceived() {
    Map<String, List<List<Object>>> tables = new LinkedHashMap<>();
    for (String name : TABLES) {
      ContractTables.Table contract = ContractTables.table(name);
      List<String> columns =
          contract.schema().getFields().stream().map(field -> field.name()).toList();
      int version = columns.indexOf(contract.version());
      Map<List<Object>, List<Object>> latest = new HashMap<>();
      for (List<Object> received : CollectingRowSink.received(name)) {
        List<Object> key =
            contract.key().stream().map(k -> received.get(columns.indexOf(k))).toList();
        latest.merge(
            key,
            received,
            (kept, next) -> (Long) next.get(version) > (Long) kept.get(version) ? next : kept);
      }
      tables.put(name, sorted(new ArrayList<>(latest.values())));
    }
    return tables;
  }

  /** null이 들어갈 수 있는 값 목록. */
  static List<Object> row(Object... values) {
    return Arrays.asList(values);
  }

  static List<List<Object>> sorted(List<List<Object>> rows) {
    List<List<Object>> copy = new ArrayList<>(rows);
    copy.sort(Comparator.comparing(Object::toString));
    return copy;
  }
}
