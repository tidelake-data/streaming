package io.tidelake.streaming.cdctables.function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tidelake.streaming.cdctables.CdcSchemas;
import io.tidelake.streaming.cdctables.Changes;
import io.tidelake.streaming.connectors.RawMessage;
import io.tidelake.streaming.serialization.InMemorySchemas;
import java.util.List;
import java.util.Queue;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 연산자 테스트 하네스로 해독과 키별 순서 판정을 미니 클러스터 없이 본다. */
class LatestChangeFunctionTest {
  private static final int PRICE = 3;

  private final RowType bronzeType = FlinkSchemaUtil.convert(Changes.PRODUCTS.bronzeSchema());
  private final RowType silverType = FlinkSchemaUtil.convert(Changes.PRODUCTS.silverSchema());
  private static final DecodeFunction.DlqRoute ROUTE =
      new DecodeFunction.DlqRoute(CdcSchemas.DLQ_TOPIC, "cdc-tables");
  private final DecodeFunction function =
      new DecodeFunction(CdcSchemas.factory(), Changes.PRODUCTS, bronzeType, silverType, ROUTE);
  private OneInputStreamOperatorTestHarness<RowData, RowData> decode;
  private KeyedOneInputStreamOperatorTestHarness<String, RowData, RowData> latest;

  @BeforeEach
  void open() throws Exception {
    decode = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(function));
    decode.open();
    latest =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(new LatestChangeFunction(silverType, "source_lsn")),
            row -> row.getString(0).toString(),
            Types.STRING);
    // 곁 출력에서 꺼낸 행은 BinaryRowData다. 출력 serializer를 정하지 않으면 하네스가 Kryo로 복사하다 실패한다.
    latest.setup(new RowDataSerializer(silverType));
    latest.open();
  }

  @AfterEach
  void close() throws Exception {
    decode.close();
    latest.close();
  }

  private void decode(GenericRecord change, int partition, long offset) throws Exception {
    decode.processElement(new StreamRecord<>(Changes.message(change, partition, offset)));
  }

  private RowData lastBronze() {
    List<RowData> rows = decode.extractOutputValues();
    return rows.get(rows.size() - 1);
  }

  private RowData lastSilver() {
    RowData last = null;
    // 하네스는 곁 출력에 아무것도 나가지 않았으면 null을 돌려준다.
    Queue<StreamRecord<RowData>> records = decode.getSideOutput(function.silver());
    if (records == null) {
      return null;
    }
    for (StreamRecord<RowData> record : records) {
      last = record.getValue();
    }
    return last;
  }

  private RowData silver(String productId, String op, Long lsn, long price) throws Exception {
    decode(Changes.product(productId, op, lsn, price), 0, 0L);
    return lastSilver();
  }

  private void feed(String productId, String op, long lsn, long price) throws Exception {
    latest.processElement(new StreamRecord<>(silver(productId, op, lsn, price)));
  }

  private List<Long> prices() {
    return latest.extractOutputValues().stream().map(row -> row.getLong(PRICE)).toList();
  }

  @Test
  @DisplayName("[CDC-R7] 삭제 레코드는 삭제 행으로, 그 밖의 종류는 고쳐 쓰는 행으로 해독된다")
  void decodesDeletesAsDeleteRows() throws Exception {
    assertThat(silver("p1", "d", 5L, 1L).getRowKind()).isEqualTo(RowKind.DELETE);
    for (String op : new String[] {"c", "u", "r"}) {
      assertThat(silver("p1", op, 5L, 1L).getRowKind()).isEqualTo(RowKind.INSERT);
    }
    RowData row = silver("p1", "c", 7L, 900L);
    assertThat(row.getString(0)).hasToString("p1");
    assertThat(row.getLong(PRICE)).isEqualTo(900L);
    assertThat(row.getTimestamp(5, 6).toInstant()).hasToString(Changes.UPDATED_AT);
    assertThat(row.getLong(6)).isEqualTo(7L);
  }

  @Test
  @DisplayName("[BRONZE-R10] 레코드마다 bronze 행 하나가 나오고, 삭제도 값이 그대로인 추가 행이다")
  void decodesEveryRecordAsABronzeRow() throws Exception {
    decode(Changes.product("p1", "c", 5L, 100L), 1, 10L);
    decode(Changes.product("p1", "d", 6L, 100L), 2, 11L);

    assertThat(decode.extractOutputValues()).hasSize(2);
    RowData row = lastBronze();
    assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
    assertThat(row.getString(0)).hasToString("p1");
    assertThat(row.getLong(PRICE)).isEqualTo(100L);
    // bronze는 값을 바꾸지 않는다. 시각은 커넥터가 보낸 문자열 그대로다.
    assertThat(row.getString(5)).hasToString(Changes.UPDATED_AT);
    assertThat(row.getString(6)).hasToString("d");
    assertThat(row.getLong(7)).isEqualTo(6L);
    assertThat(row.getLong(8)).isEqualTo(Changes.COMMITTED_MS);
    assertThat(row.getTimestamp(9, 6).getMillisecond()).isEqualTo(Changes.COMMITTED_MS);
    assertThat(row.getInt(10)).isEqualTo(2);
    assertThat(row.getLong(11)).isEqualTo(11L);
    assertThat(row.getTimestamp(12, 6).toInstant()).isEqualTo(Changes.KAFKA_TIME);
  }

  @Test
  @DisplayName("[BRONZE-R10] 값이 없는 메시지는 레코드가 아니라서 어느 쪽에도 내지 않는다")
  void messageWithoutValueIsDropped() throws Exception {
    decode.processElement(
        new StreamRecord<>(RawMessage.toRow(new byte[] {1}, null, 0, 3L, Changes.KAFKA_TIME)));

    assertThat(decode.extractOutputValues()).isEmpty();
    assertThat(lastSilver()).isNull();
  }

  @Test
  @DisplayName("[CDCOPS-R1] 읽지 못하는 값은 잡을 실패시키지 않고 bronze와 silver 대신 격리 출력으로 나간다")
  void undecodableValueGoesToQuarantine() throws Exception {
    decode.processElement(
        new StreamRecord<>(
            RawMessage.toRow(null, new byte[] {9, 9, 9}, 0, 0L, Changes.KAFKA_TIME)));

    assertThat(decode.extractOutputValues()).isEmpty();
    assertThat(lastSilver()).isNull();
    assertThat(decode.getSideOutput(DecodeFunction.QUARANTINE)).hasSize(1);
  }

  @Test
  @DisplayName("[CDCOPS-R1] 격리 레코드의 스키마가 격리 토픽 주제에 등록돼 있지 않으면 연산자가 시작하지 않는다")
  void unregisteredQuarantineSchemaRefusesToStart() throws Exception {
    // 공용 가짜 레지스트리는 행동 이벤트의 격리 주제만 안다.
    DecodeFunction unregistered =
        new DecodeFunction(
            InMemorySchemas.factory(), Changes.PRODUCTS, bronzeType, silverType, ROUTE);
    OneInputStreamOperatorTestHarness<RowData, RowData> harness =
        new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(unregistered));

    try {
      assertThatThrownBy(harness::open).hasMessageContaining(CdcSchemas.DLQ_TOPIC);
    } finally {
      harness.close();
    }
  }

  @Test
  @DisplayName("[CDC-R7] 같은 키의 변경이 위치 순서대로 오면 모두 통과한다")
  void passesChangesInOrder() throws Exception {
    feed("p1", "c", 10, 100);
    feed("p1", "u", 20, 200);
    feed("p1", "u", 30, 300);

    assertThat(prices()).containsExactly(100L, 200L, 300L);
  }

  @Test
  @DisplayName("[CDC-R7] 앞선 위치의 변경이 뒤늦게 오면 버려, 위치가 큰 쪽이 남는다")
  void dropsChangesOlderThanTheApplied() throws Exception {
    feed("p1", "u", 30, 300);
    feed("p1", "u", 20, 200);
    feed("p1", "c", 10, 100);

    assertThat(prices()).containsExactly(300L);
  }

  @Test
  @DisplayName("[CDC-R7] 삭제 뒤에 그보다 앞선 변경이 다시 와도 행이 되살아나지 않는다")
  void staleChangeDoesNotReviveADeletedRow() throws Exception {
    feed("p1", "c", 10, 100);
    feed("p1", "d", 20, 100);
    feed("p1", "c", 10, 100);

    assertThat(latest.extractOutputValues().stream().map(RowData::getRowKind))
        .containsExactly(RowKind.INSERT, RowKind.DELETE);
  }

  @Test
  @DisplayName("[CDC-R7] 같은 위치의 변경이 다시 오면 통과시킨다(같은 값으로 고쳐 쓴다)")
  void replaysOfTheSameChangePass() throws Exception {
    feed("p1", "u", 20, 200);
    feed("p1", "u", 20, 200);

    assertThat(prices()).containsExactly(200L, 200L);
  }

  @Test
  @DisplayName("[CDC-R7] 순서 판정은 키마다 따로다. 다른 키의 위치와 비교하지 않는다")
  void positionsAreComparedPerKey() throws Exception {
    feed("p1", "u", 30, 300);
    feed("p2", "c", 10, 100);

    assertThat(prices()).containsExactly(300L, 100L);
    assertThat(latest.numKeyedStateEntries()).isEqualTo(2);
  }
}
