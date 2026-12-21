package io.tidelake.streaming.connectors;

import com.clickhouse.client.api.Client;
import io.tidelake.streaming.serialization.ContractTables;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.connector.clickhouse.convertor.ClickHouseConvertor;
import org.apache.flink.connector.clickhouse.sink.ClickHouseAsyncSink;
import org.apache.flink.connector.clickhouse.sink.ClickHouseClientConfig;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

/**
 * ClickHouse에 붙는 어댑터: 테이블 준비와 sink 조립. 로직은 없다.
 *
 * <p>전달은 적어도 한 번이다(커넥터가 정확히 한 번을 지원하지 않는다). 테이블이 ReplacingMergeTree라 같은 행이 다시 가도 결과가 같다(메인 레포
 * ADR-0009). 실제 서버가 있어야 돌아서 단위 테스트 커버리지에서 뺐고, 메인 레포의 e2e가 검증한다(GOLD-R11).
 */
public final class ClickHouseSinks {
  private ClickHouseSinks() {}

  /** 테이블이 없으면 계약의 스키마로 만든다. 데이터베이스와 계정, 권한은 infra가 선언한다. */
  public static void ensureTable(
      ClickHouseSettings settings, ContractTables.Table table, String versionColumn) {
    String statement = ClickHouseTables.createTable(table, versionColumn);
    try (Client client = config(settings, table).createClient()) {
      client.query(statement).get().close();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while creating table " + table.name(), e);
    } catch (Exception e) {
      throw new IllegalStateException("cannot create ClickHouse table " + table.name(), e);
    }
  }

  /** 계약의 테이블 한 행(RowData)을 그 테이블에 쓰는 sink. 묶음 크기와 재시도는 커넥터의 기본값을 쓴다. */
  public static Sink<RowData> rows(
      ClickHouseSettings settings, ContractTables.Table table, RowType rowType) {
    return ClickHouseAsyncSink.<RowData>builder()
        .setElementConverter(
            new ClickHouseConvertor<>(RowData.class, ClickHouseRowMapper.of(table, rowType)))
        .setClickHouseClientConfig(config(settings, table))
        .build();
  }

  private static ClickHouseClientConfig config(
      ClickHouseSettings settings, ContractTables.Table table) {
    return new ClickHouseClientConfig(
        settings.url(), settings.user(), settings.password(), table.namespace(), table.shortName());
  }
}
