package io.tidelake.streaming.goldbehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class CdcWatermarksTest {
  /** 받은 신호를 차례로 적는다. */
  private static final class Recording implements WatermarkOutput {
    final List<String> signals = new ArrayList<>();

    @Override
    public void emitWatermark(Watermark watermark) {
      signals.add("watermark " + watermark.getTimestamp());
    }

    @Override
    public void markIdle() {
      signals.add("idle");
    }

    @Override
    public void markActive() {
      signals.add("active");
    }
  }

  @Test
  @DisplayName("[ENRICH-R9] CDC 입력은 워터마크를 내지 않고 언제나 유휴로 표시해 결합의 워터마크를 붙잡지 않는다")
  void cdcInputsAreAlwaysIdle() {
    WatermarkGenerator<RowData> generator = CdcWatermarks.idle().createWatermarkGenerator(null);
    Recording output = new Recording();

    generator.onEvent(GenericRowData.of(1L), 1_000L, output);
    generator.onPeriodicEmit(output);
    generator.onEvent(GenericRowData.of(2L), 2_000L, output);
    generator.onPeriodicEmit(output);

    assertThat(output.signals).containsExactly("idle", "idle");
  }
}
