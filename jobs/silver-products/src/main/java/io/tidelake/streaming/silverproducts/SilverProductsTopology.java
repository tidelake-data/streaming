package io.tidelake.streaming.silverproducts;

import io.tidelake.streaming.silverproducts.function.DecodeFunction;
import io.tidelake.streaming.silverproducts.function.LatestChangeFunction;
import io.tidelake.streaming.silverproducts.rule.ProductSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;

/** 변경 레코드를 읽어 상품마다 최신 값 하나를 silver.products에 둔다. */
final class SilverProductsTopology {
  static final String JOB = "silver-products";
  static final TableIdentifier TABLE = TableIdentifier.of("silver", "products");
  // 세이브포인트 복원이 이 값들에 묶인다. 한번 정하면 바꾸지 않는다.
  static final String DECODE_UID = "silver-products-decode";
  static final String LATEST_UID = "silver-products-latest";
  static final String SINK_UID_PREFIX = "silver-products-sink";

  private SilverProductsTopology() {}

  /** 행의 첫 컬럼이 아니라 이름으로 키를 찾는다. 계약의 필드 순서가 바뀌어도 같은 키를 쓴다. */
  private static final class ProductIdKey implements KeySelector<RowData, String> {
    private static final long serialVersionUID = 1L;
    private final int index;

    ProductIdKey(RowType rowType) {
      this.index = rowType.getFieldIndex(ProductSchema.PRODUCT_ID);
    }

    @Override
    public String getKey(RowData row) {
      return row.getString(index).toString();
    }
  }

  /**
   * 값을 읽고, 상품마다 나중 위치의 변경만 남겨, 테이블에 키로 고쳐 쓰거나 지운다(CDC-R7).
   *
   * <p>재시작 때 결과가 같은 이유: 읽은 위치와 상품별 위치 상태, 테이블의 커밋이 같은 체크포인트에 묶인다. 다시 읽은 변경은 같은 키를 같은 값으로 고쳐 쓴다.
   */
  static void build(
      DataStream<byte[]> values, DecodeFunction decode, RowType rowType, TableLoader tableLoader) {
    DataStream<RowData> changes = values.process(decode).uid(DECODE_UID).name("decode");
    DataStream<RowData> latest =
        changes
            .keyBy(new ProductIdKey(rowType), Types.STRING)
            .process(new LatestChangeFunction(rowType, ProductSchema.SOURCE_LSN))
            .uid(LATEST_UID)
            .name("latest");
    // 키(테이블의 식별자 필드)로 고쳐 쓴다. 같은 키가 한 작업으로 가야 하므로 쓰는 병렬도는 1이다.
    FlinkSink.forRowData(latest)
        .tableLoader(tableLoader)
        .upsert(true)
        .writeParallelism(1)
        .uidPrefix(SINK_UID_PREFIX)
        .append();
  }
}
