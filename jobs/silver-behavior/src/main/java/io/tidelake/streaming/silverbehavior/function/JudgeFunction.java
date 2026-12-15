package io.tidelake.streaming.silverbehavior.function;

import io.tidelake.streaming.serialization.ConfluentWire;
import io.tidelake.streaming.serialization.ContractSchemas;
import io.tidelake.streaming.serialization.QuarantineRecords;
import io.tidelake.streaming.serialization.SchemaSourceFactory;
import io.tidelake.streaming.silverbehavior.model.Limits;
import io.tidelake.streaming.silverbehavior.rule.BehaviorRules;
import io.tidelake.streaming.silverbehavior.rule.Verdict;
import java.io.Serializable;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * bronze 행을 규칙으로 판정한다. 통과한 것은 silver의 행으로 내보내고, 걸린 것은 격리 출력으로 보낸다(SILVER-R4, R5).
 *
 * <p>상태가 없다. 판정은 {@link BehaviorRules}가 한다.
 */
public final class JudgeFunction extends ProcessFunction<RowData, RowData>
    implements ResultTypeQueryable<RowData> {
  private static final long serialVersionUID = 1L;

  /** 격리 출력. 값은 격리 토픽에 그대로 실을 수 있게 전송 형식으로 직렬화된 격리 레코드다. */
  public static final OutputTag<byte[]> QUARANTINE =
      new OutputTag<>("quarantine", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);

  /** bronze 행의 원본이 있던 토픽, 격리 토픽, 이 잡의 이름. */
  public record Route(String sourceTopic, String dlqTopic, String job) implements Serializable {}

  private final SchemaSourceFactory schemaSourceFactory;
  private final RowLayout layout;
  private final RowType silverType;
  private final Limits limits;
  private final Route route;
  private transient int quarantineSchemaId;
  private transient Counter quarantined;

  public JudgeFunction(
      SchemaSourceFactory schemaSourceFactory,
      RowLayout layout,
      RowType silverType,
      Limits limits,
      Route route) {
    this.schemaSourceFactory = schemaSourceFactory;
    this.layout = layout;
    this.silverType = silverType;
    this.limits = limits;
    this.route = route;
  }

  @Override
  public void open(OpenContext context) throws Exception {
    // 격리 레코드의 스키마가 등록돼 있지 않으면 시작하지 않는다. 격리할 수 없는 채로 돌지 않게 한다.
    quarantineSchemaId =
        schemaSourceFactory
            .open()
            .idOf(route.dlqTopic() + "-value", ContractSchemas.quarantinedRecord());
    quarantined = getRuntimeContext().getMetricGroup().counter("quarantined");
  }

  @Override
  public void processElement(RowData bronzeRow, Context context, Collector<RowData> out) {
    Verdict verdict = BehaviorRules.judge(layout.facts(bronzeRow), limits);
    if (verdict instanceof Verdict.Quarantined rejected) {
      // 원본 바이트는 싣지 않는다. 원본은 bronze의 그 행이고 위치로 찾아간다.
      context.output(
          QUARANTINE,
          ConfluentWire.encode(
              quarantineSchemaId,
              QuarantineRecords.of(
                  layout.source(bronzeRow, route.sourceTopic()),
                  rejected.reason(),
                  rejected.detail(),
                  route.job())));
      quarantined.inc();
      return;
    }
    out.collect(layout.toSilver(bronzeRow));
  }

  @Override
  public TypeInformation<RowData> getProducedType() {
    return InternalTypeInfo.of(silverType);
  }
}
