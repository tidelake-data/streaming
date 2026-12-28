package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.goldbehavior.function.CdcWatermarks;
import io.tidelake.streaming.goldbehavior.function.ExportFunction;
import io.tidelake.streaming.goldbehavior.function.GoldRows;
import io.tidelake.streaming.goldbehavior.function.GoldTypes;
import io.tidelake.streaming.goldbehavior.function.PartialSumFunction;
import io.tidelake.streaming.goldbehavior.function.SaltedKey;
import io.tidelake.streaming.goldbehavior.function.SilverRows;
import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import io.tidelake.streaming.goldbehavior.model.CountKey;
import io.tidelake.streaming.goldbehavior.model.Limits;
import io.tidelake.streaming.goldbehavior.model.ProductKey;
import io.tidelake.streaming.goldbehavior.model.ProductSum;
import io.tidelake.streaming.goldbehavior.model.SessionSummary;
import io.tidelake.streaming.goldbehavior.model.WindowKey;
import io.tidelake.streaming.goldbehavior.rule.BehaviorCounts;
import io.tidelake.streaming.goldbehavior.rule.ProductActivity;
import io.tidelake.streaming.goldbehavior.rule.SessionFunnels;
import io.tidelake.streaming.goldbehavior.rule.Windows;
import java.time.Duration;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.function.SerializableFunction;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.StreamingStartingStrategy;

/**
 * silver의 행을 네 갈래로 집계해 gold 테이블과 ClickHouse 사본에 적재한다. 넷째 갈래(카테고리)는 bronze의 상품·주문 변경을 함께 읽는다 ({@link
 * CategoryActivityTopology}, ENRICHOPS-R4). 로직은 없다.
 */
final class GoldBehaviorTopology {
  static final String JOB = "gold-behavior";
  static final TableIdentifier SILVER_TABLE = TableIdentifier.of("silver", "behavior_events");
  // 세이브포인트 복원이 이 값에 묶인다. 한번 정하면 바꾸지 않는다.
  static final String SOURCE_UID = "gold-behavior-source";
  static final TableIdentifier PRODUCTS_TABLE = TableIdentifier.of("bronze", "cdc_products");
  static final TableIdentifier ORDERS_TABLE = TableIdentifier.of("bronze", "cdc_orders");
  static final String PRODUCTS_SOURCE_UID = "gold-behavior-products-source";
  static final String ORDERS_SOURCE_UID = "gold-behavior-orders-source";
  // 상태 없는 연산자에도 uid를 준다. HA 복원은 상태가 빈 연산자도 짝을 찾는데, 자동 uid는 흐름이 바뀌면 달라진다.
  static final String UID_PREFIX = "gold-behavior-";
  // 도착 시각 컬럼(SILVER-R9). 워터마크를 여기서 만든다.
  private static final String ARRIVAL_COLUMN = "kafka_timestamp";

  /**
   * 집계의 설정.
   *
   * @param partialInterval 1차 집계가 부분 합을 내보내는 주기(처리 시간)
   * @param exportInterval 바뀐 키의 값을 내보내는 주기(처리 시간, GOLD-R5)
   * @param buckets 쏠림을 풀 분산 번호의 수(GOLD-R9, ENRICHOPS-R2)
   * @param correction 상품 판이 늦게 와도 앞서 낸 몫을 고치는 기간(ENRICH-R7)
   */
  record Settings(
      Limits limits,
      Duration partialInterval,
      Duration exportInterval,
      int buckets,
      Duration correction) {}

  /** 테이블 하나의 적재 대상: 행의 형식, Iceberg 테이블, ClickHouse 사본으로 가는 sink. */
  record Target(RowType rowType, TableLoader iceberg, Sink<RowData> clickhouse) {}

  record Targets(Target counts, Target products, Target sessions, Target categories) {}

  /** bronze의 상품·주문 변경 행과 그 형식(ENRICHOPS-R4). */
  record Cdc(
      DataStream<RowData> products,
      RowType productsType,
      DataStream<RowData> orders,
      RowType ordersType) {}

  /** 구간 집계 하나: 입력의 분산 번호를 붙인 키, 입력 하나의 몫, 합치는 방법. */
  record Aggregation<I, K extends WindowKey, A>(
      SaltedKey<I, K> key,
      TypeInformation<K> keyType,
      SerializableFunction<I, A> single,
      ReduceFunction<A> merge,
      TypeInformation<A> sumType) {}

  private GoldBehaviorTopology() {}

  /**
   * silver 테이블을 처음부터 읽고 새 스냅숏을 이어 읽는 source(GOLD-R1).
   *
   * <p>워터마크는 silver 잡과 같이 도착 시각(kafka_timestamp)에서 만든다. 발생 시각은 클라이언트가 보낸 값이라 쓰지 않는다. 워터마크는 집계 상태를
   * 지우는 데만 쓰고 값을 내는 때와는 무관하다.
   */
  static IcebergSource<RowData> source(TableLoader silver, Duration monitorInterval) {
    return IcebergSource.forRowData()
        .tableLoader(silver)
        .streaming(true)
        .streamingStartingStrategy(StreamingStartingStrategy.TABLE_SCAN_THEN_INCREMENTAL)
        .monitorInterval(monitorInterval)
        .watermarkColumn(ARRIVAL_COLUMN)
        .build();
  }

  /**
   * bronze의 CDC 테이블을 처음부터 읽고 새 스냅숏을 이어 읽는 source(ENRICHOPS-R4). 워터마크 컬럼은 두지 않는다(입력은 언제나 유휴다, {@link
   * CdcWatermarks}).
   */
  static IcebergSource<RowData> cdcSource(TableLoader table, Duration monitorInterval) {
    return IcebergSource.forRowData()
        .tableLoader(table)
        .streaming(true)
        .streamingStartingStrategy(StreamingStartingStrategy.TABLE_SCAN_THEN_INCREMENTAL)
        .monitorInterval(monitorInterval)
        .build();
  }

  /** CDC source를 잇는다. 워터마크를 내지 않고 언제나 유휴로 표시해 결합의 워터마크를 붙잡지 않는다(ENRICH-R9). */
  static DataStream<RowData> readCdc(
      StreamExecutionEnvironment env,
      IcebergSource<RowData> source,
      RowType type,
      String name,
      String uid) {
    return env.fromSource(source, CdcWatermarks.idle(), name, InternalTypeInfo.of(type)).uid(uid);
  }

  static DataStream<RowData> read(
      StreamExecutionEnvironment env, IcebergSource<RowData> source, RowType silverType) {
    // 워터마크는 source가 낸다. 레코드에서 다시 만들지 않는다.
    return env.fromSource(
            source, WatermarkStrategy.noWatermarks(), "silver", InternalTypeInfo.of(silverType))
        .uid(SOURCE_UID);
  }

  /**
   * 읽은 행을 네 갈래(종류·플랫폼별 건수, 상품별 활동, 세션 요약, 카테고리)로 집계해 적재한다.
   *
   * <p>재시작 때 값이 어긋나지 않는 방식(GOLD-R10): silver를 읽은 위치와 집계 상태, Iceberg 커밋이 같은 체크포인트에 묶인다. Iceberg는 키로
   * 고쳐 쓰고(upsert) 커밋한 체크포인트 번호를 스냅숏에 남겨 같은 것을 다시 커밋하지 않는다. ClickHouse 쪽은 적어도 한 번이다: 같은 행이 다시 가도 그
   * 키에 이벤트를 가장 많이 반영한 행이 남는다(메인 레포 ADR-0009). 카테고리 테이블은 내보낸 시각이 가장 큰 행이 남는다(ENRICHOPS-R1).
   */
  static void build(
      DataStream<RowData> silverRows,
      RowType silverType,
      Cdc cdc,
      Settings settings,
      Targets targets) {
    DataStream<BehaviorEvent> events =
        silverRows
            .map(SilverRows.of(silverType), GoldTypes.EVENT)
            .uid(UID_PREFIX + "to-event")
            .name("to-event");
    Limits limits = settings.limits();
    Duration window = limits.window();

    DataStream<Tuple2<CountKey, Long>> counts =
        windowed(
            events,
            "counts",
            new Aggregation<BehaviorEvent, CountKey, Long>(
                SaltedKey.byEventId(event -> BehaviorCounts.key(event, window), settings.buckets()),
                GoldTypes.COUNT_KEY,
                event -> 1L,
                Long::sum,
                Types.LONG),
            settings);
    load(counts, GoldRows.counts(columns(targets.counts())), "counts", targets.counts());

    DataStream<Tuple2<ProductKey, ProductSum>> products =
        windowed(
            events
                .filter(ProductActivity::hasProduct)
                .uid(UID_PREFIX + "with-product")
                .name("with-product"),
            "products",
            new Aggregation<BehaviorEvent, ProductKey, ProductSum>(
                SaltedKey.byEventId(
                    event -> ProductActivity.key(event, window), settings.buckets()),
                GoldTypes.PRODUCT_KEY,
                ProductActivity::of,
                ProductActivity::merge,
                GoldTypes.PRODUCT_SUM),
            settings);
    load(products, GoldRows.products(columns(targets.products())), "products", targets.products());

    sessions(events, settings, targets.sessions());

    CategoryActivityTopology.build(events, cdc, settings, targets.categories());
  }

  /** 세션 요약. 세션은 쏠리는 키가 아니다(방문 하나의 이벤트 수는 작다). 분산 번호 없이 바로 묶는다. */
  private static void sessions(DataStream<BehaviorEvent> events, Settings settings, Target target) {
    Limits limits = settings.limits();
    DataStream<Tuple2<String, SessionSummary>> sessions =
        events
            .keyBy(BehaviorEvent::sessionId, Types.STRING)
            .process(
                new ExportFunction<String, BehaviorEvent, SessionSummary>(
                    SessionFunnels::of,
                    SessionFunnels::merge,
                    new ExportFunction.Lifetime<>(
                        (session, event) -> SessionFunnels.expiresAt(event.arrivedAtMs(), limits),
                        limits.sessionMemory()),
                    GoldTypes.SESSION_SUMMARY,
                    settings.exportInterval()),
                GoldTypes.keyed(Types.STRING, GoldTypes.SESSION_SUMMARY))
            .uid(UID_PREFIX + "sessions")
            .name("sessions");
    load(sessions, GoldRows.sessions(columns(target)), "sessions", target);
  }

  /**
   * 구간 집계를 두 단계로 잇는다(쏠림 대응, GOLD-R9, ENRICHOPS-R2).
   *
   * <p>1차는 키에 분산 번호를 붙여 묶고 부분 합을 주기마다 낸다. 2차는 원래 키로 묶어 부분 합을 더하고 바뀐 값을 내보낸다. 한 키에 이벤트가 몰려도 원시 이벤트는
   * 1차의 여러 병렬 작업으로 나뉘고, 2차는 키마다 주기에 분산 번호 수만큼의 부분 합만 받는다.
   */
  static <I, K extends WindowKey, A> DataStream<Tuple2<K, A>> windowed(
      DataStream<I> inputs, String name, Aggregation<I, K, A> aggregation, Settings settings) {
    Limits limits = settings.limits();
    TypeInformation<Tuple2<K, A>> valueType =
        GoldTypes.keyed(aggregation.keyType(), aggregation.sumType());
    return inputs
        .keyBy(aggregation.key(), GoldTypes.salted(aggregation.keyType()))
        .process(
            new PartialSumFunction<>(
                aggregation.single(),
                aggregation.merge(),
                aggregation.sumType(),
                limits,
                settings.partialInterval()),
            valueType)
        .uid(UID_PREFIX + name + "-partial")
        .name(name + "-partial")
        .keyBy(partial -> partial.f0, aggregation.keyType())
        .process(
            new ExportFunction<K, Tuple2<K, A>, A>(
                partial -> partial.f1,
                aggregation.merge(),
                ExportFunction.Lifetime.until(
                    (key, partial) -> Windows.expiresAt(key.windowStartMs(), limits)),
                aggregation.sumType(),
                settings.exportInterval()),
            valueType)
        .uid(UID_PREFIX + name + "-merge")
        .name(name + "-merge");
  }

  /** 같은 행을 Iceberg 테이블과 ClickHouse 사본 두 곳으로 보낸다. */
  static <T> void load(
      DataStream<T> values, MapFunction<T, RowData> toRow, String name, Target target) {
    DataStream<RowData> rows =
        values
            .map(toRow, InternalTypeInfo.of(target.rowType()))
            .uid(UID_PREFIX + name + "-rows")
            .name(name + "-rows");
    // 키(테이블의 식별자 필드)로 고쳐 쓴다(GOLD-R6). 같은 키가 한 작업으로 가야 하므로 쓰는 병렬도는 1이다.
    FlinkSink.forRowData(rows)
        .tableLoader(target.iceberg())
        .upsert(true)
        .writeParallelism(1)
        .uidPrefix(UID_PREFIX + name + "-iceberg")
        .append();
    rows.sinkTo(target.clickhouse())
        .uid(UID_PREFIX + name + "-clickhouse")
        .name(name + "-clickhouse");
  }

  static List<String> columns(Target target) {
    return target.rowType().getFieldNames();
  }
}
