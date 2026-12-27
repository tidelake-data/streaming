package io.tidelake.streaming.goldbehavior.function;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.table.data.RowData;

/**
 * CDC 입력(bronze.cdc_products, bronze.cdc_orders)의 워터마크 전략: 워터마크를 내지 않고 언제나 유휴로 표시한다.
 *
 * <p>입력이 여럿인 연산자의 워터마크는 입력들의 최솟값이다. 변경이 드문 CDC 입력이 워터마크를 내면 결합 연산자와 그 뒤 집계의 상태가 지워지지 않는다. 유휴로 표시한
 * 입력은 최솟값 계산에서 빠져 워터마크는 이벤트 입력(도착 시각)에서만 온다(ENRICH-R9, 메인 레포 설계 014의 "워터마크").
 */
public final class CdcWatermarks {
  private CdcWatermarks() {}

  public static WatermarkStrategy<RowData> idle() {
    return context -> new AlwaysIdle();
  }

  private static final class AlwaysIdle implements WatermarkGenerator<RowData> {
    @Override
    public void onEvent(RowData event, long eventTimestamp, WatermarkOutput output) {
      // 레코드로 워터마크를 만들지 않는다.
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      output.markIdle();
    }
  }
}
