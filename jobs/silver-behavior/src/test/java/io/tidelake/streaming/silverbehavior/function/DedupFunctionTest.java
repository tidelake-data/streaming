package io.tidelake.streaming.silverbehavior.function;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.serialization.ContractFixtures;
import io.tidelake.streaming.silverbehavior.BronzeTableFixture;
import io.tidelake.streaming.silverbehavior.model.Limits;
import io.tidelake.streaming.silverbehavior.rule.SilverSchema;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 연산자 테스트 하네스로 이벤트와 워터마크를 직접 넣어 상태와 타이머를 본다. */
class DedupFunctionTest {
  private static final Limits LIMITS =
      new Limits(Duration.ofMinutes(5), Duration.ofHours(1), Duration.ofMinutes(1));
  private static final Instant NOON = Instant.parse("2026-12-15T12:00:00Z");
  private static final long EXPIRY = Instant.parse("2026-12-15T13:01:00Z").toEpochMilli();

  private final RowType silverType =
      FlinkSchemaUtil.convert(SilverSchema.tableSchema(ContractFixtures.schema()));
  private final RowLayout layout = RowLayout.of(BronzeTableFixture.rowType(), silverType);
  private KeyedOneInputStreamOperatorTestHarness<String, RowData, RowData> harness;

  @BeforeEach
  void open() throws Exception {
    harness =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(new DedupFunction(layout, LIMITS)),
            new EventIdKey(layout),
            Types.STRING);
    harness.open();
  }

  @AfterEach
  void close() throws Exception {
    harness.close();
  }

  /** 정오에 발생한 이벤트의 silver 행. */
  private RowData event(String eventId) {
    GenericRecord event = ContractFixtures.with(ContractFixtures.view(), "event_id", eventId);
    event = ContractFixtures.with(event, "occurred_at", NOON.toEpochMilli());
    return layout.toSilver(BronzeTableFixture.row(event, 0, 1L, NOON));
  }

  private List<String> emitted() {
    return harness.extractOutputValues().stream().map(layout::eventId).toList();
  }

  @Test
  @DisplayName("[SILVER-R2] 같은 event_id가 사이에 다른 이벤트를 두고 세 번 와도 처음 것만 나간다")
  void emitsOnlyTheFirstOfRepeatedEvents() throws Exception {
    harness.processElement(new StreamRecord<>(event("a")));
    harness.processElement(new StreamRecord<>(event("b")));
    harness.processElement(new StreamRecord<>(event("a")));
    harness.processElement(new StreamRecord<>(event("c")));
    harness.processElement(new StreamRecord<>(event("a")));

    assertThat(emitted()).containsExactly("a", "b", "c");
  }

  @Test
  @DisplayName("[SILVER-R6] 워터마크가 발생 시각 + 판정 기간 + 순서 어긋남 허용을 지나면 그 키의 상태가 없다")
  void clearsStateOnceTheWatermarkPassesTheRetention() throws Exception {
    harness.processElement(new StreamRecord<>(event("a")));
    harness.processElement(new StreamRecord<>(event("b")));
    assertThat(harness.numKeyedStateEntries()).isEqualTo(2);
    assertThat(harness.numEventTimeTimers()).isEqualTo(2);

    harness.processWatermark(new Watermark(EXPIRY));

    assertThat(harness.numKeyedStateEntries()).isZero();
    assertThat(harness.numEventTimeTimers()).isZero();
  }

  @Test
  @DisplayName("[SILVER-R6] 판정 기간이 끝나기 전에는 상태가 남아 중복을 걸러 낸다")
  void keepsStateUntilTheRetentionEnds() throws Exception {
    harness.processElement(new StreamRecord<>(event("a")));

    harness.processWatermark(new Watermark(EXPIRY - 1));
    harness.processElement(new StreamRecord<>(event("a")));

    assertThat(harness.numKeyedStateEntries()).isEqualTo(1);
    assertThat(emitted()).containsExactly("a");
  }

  @Test
  @DisplayName("[SILVER-R2] 중복은 타이머를 새로 걸지 않는다(상태가 처음 것의 기간으로 지워진다)")
  void duplicatesDoNotExtendTheRetention() throws Exception {
    harness.processElement(new StreamRecord<>(event("a")));
    harness.processElement(new StreamRecord<>(event("a")));

    assertThat(harness.numEventTimeTimers()).isEqualTo(1);
  }
}
