package io.tidelake.streaming.silverproducts.function;

import static org.assertj.core.api.Assertions.assertThat;

import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.InMemorySchemas;
import io.tidelake.streaming.silverproducts.Changes;
import io.tidelake.streaming.silverproducts.rule.ProductSchema;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 연산자 테스트 하네스로 해독과 상품별 순서 판정을 미니 클러스터 없이 본다. */
class LatestChangeFunctionTest {
  private static final int PRICE = 3;

  private final RowType rowType =
      FlinkSchemaUtil.convert(ProductSchema.tableSchema(ContractSchemas.productChange()));
  private OneInputStreamOperatorTestHarness<byte[], RowData> decode;
  private KeyedOneInputStreamOperatorTestHarness<String, RowData, RowData> latest;

  @BeforeEach
  void open() throws Exception {
    decode =
        new OneInputStreamOperatorTestHarness<>(
            new ProcessOperator<>(
                new DecodeFunction(
                    InMemorySchemas.factory(), ContractSchemas.productChange(), rowType)));
    decode.open();
    latest =
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(new LatestChangeFunction(rowType, "source_lsn")),
            row -> row.getString(0).toString(),
            Types.STRING);
    latest.open();
  }

  @AfterEach
  void close() throws Exception {
    decode.close();
    latest.close();
  }

  private RowData row(String productId, String op, Long lsn, long price) throws Exception {
    decode.processElement(
        new StreamRecord<>(Changes.wire(Changes.change(productId, op, lsn, price))));
    List<RowData> rows = decode.extractOutputValues();
    return rows.get(rows.size() - 1);
  }

  private void feed(String productId, String op, long lsn, long price) throws Exception {
    latest.processElement(new StreamRecord<>(row(productId, op, lsn, price)));
  }

  private List<Long> prices() {
    return latest.extractOutputValues().stream().map(row -> row.getLong(PRICE)).toList();
  }

  @Test
  @DisplayName("[CDC-R7] 삭제 레코드는 삭제 행으로, 그 밖의 종류는 고쳐 쓰는 행으로 해독된다")
  void decodesDeletesAsDeleteRows() throws Exception {
    assertThat(row("p1", "d", 5L, 1L).getRowKind()).isEqualTo(RowKind.DELETE);
    for (String op : new String[] {"c", "u", "r"}) {
      assertThat(row("p1", op, 5L, 1L).getRowKind()).isEqualTo(RowKind.INSERT);
    }
    RowData row = row("p1", "c", 7L, 900L);
    assertThat(row.getString(0)).hasToString("p1");
    assertThat(row.getLong(PRICE)).isEqualTo(900L);
    assertThat(row.getTimestamp(5, 6).toInstant()).hasToString(Changes.UPDATED_AT);
    assertThat(row.getLong(6)).isEqualTo(7L);
  }

  @Test
  @DisplayName("[CDC-R7] 읽지 못하는 값은 건너뛰지 않고 잡을 실패시킨다")
  void undecodableValueFails() {
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> decode.processElement(new StreamRecord<>(new byte[] {9, 9, 9})))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("undecodable");
  }

  @Test
  @DisplayName("[CDC-R7] 같은 상품의 변경이 위치 순서대로 오면 모두 통과한다")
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
  @DisplayName("[CDC-R7] 삭제 뒤에 그보다 앞선 변경이 다시 와도 상품이 되살아나지 않는다")
  void staleChangeDoesNotReviveADeletedProduct() throws Exception {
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
  @DisplayName("[CDC-R7] 순서 판정은 상품마다 따로다. 다른 상품의 위치와 비교하지 않는다")
  void positionsAreComparedPerProduct() throws Exception {
    feed("p1", "u", 30, 300);
    feed("p2", "c", 10, 100);

    assertThat(prices()).containsExactly(300L, 100L);
    assertThat(latest.numKeyedStateEntries()).isEqualTo(2);
  }
}
