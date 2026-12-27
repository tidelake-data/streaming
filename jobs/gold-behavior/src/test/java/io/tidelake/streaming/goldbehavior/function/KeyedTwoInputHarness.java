package io.tidelake.streaming.goldbehavior.function;

import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.metrics.groups.InternalOperatorMetricGroup;
import org.apache.flink.runtime.metrics.util.InterceptingOperatorMetricGroup;
import org.apache.flink.runtime.metrics.util.InterceptingTaskMetricGroup;
import org.apache.flink.runtime.operators.testutils.MockEnvironmentBuilder;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;

/**
 * 키가 있는 두 입력 연산자의 테스트 하네스. Flink의 {@code KeyedTwoInputStreamOperatorTestHarness}는 실행 환경을 받지 않아 연산자가
 * 등록한 지표를 읽을 수 없다. 같은 일을 하되 지표를 가로채는 실행 환경을 쓴다.
 */
// Flink의 하네스가 Exception을 던지는 close()를 가진 AutoCloseable이다. 경고는 상속한 선언에서 나고 이 클래스가 고칠 수 없다.
@SuppressWarnings("try")
final class KeyedTwoInputHarness<K, I1, I2, O> extends AbstractStreamOperatorTestHarness<O> {
  private final KeyedCoProcessOperator<K, I1, I2, O> twoInput;

  private KeyedTwoInputHarness(
      KeyedCoProcessOperator<K, I1, I2, O> operator,
      KeySelector<I1, K> key1,
      KeySelector<I2, K> key2,
      TypeInformation<K> keyType,
      InterceptingOperatorMetricGroup metrics)
      throws Exception {
    super(
        operator,
        new MockEnvironmentBuilder()
            .setMetricGroup(
                new InterceptingTaskMetricGroup() {
                  @Override
                  public InternalOperatorMetricGroup getOrAddOperator(String name) {
                    return metrics;
                  }

                  @Override
                  public InternalOperatorMetricGroup getOrAddOperator(
                      OperatorID id, String name, Map<String, String> variables) {
                    return metrics;
                  }
                })
            .build());
    this.twoInput = operator;
    config.setStatePartitioner(0, key1);
    config.setStatePartitioner(1, key2);
    config.setStateKeySerializer(keyType.createSerializer(executionConfig.getSerializerConfig()));
    config.serializeAllConfigs();
  }

  static <K, I1, I2, O> KeyedTwoInputHarness<K, I1, I2, O> open(
      KeyedCoProcessFunction<K, I1, I2, O> function,
      KeySelector<I1, K> key1,
      KeySelector<I2, K> key2,
      TypeInformation<K> keyType,
      InterceptingOperatorMetricGroup metrics)
      throws Exception {
    KeyedTwoInputHarness<K, I1, I2, O> harness =
        new KeyedTwoInputHarness<>(
            new KeyedCoProcessOperator<>(function), key1, key2, keyType, metrics);
    harness.open();
    return harness;
  }

  void processElement1(I1 value) throws Exception {
    StreamRecord<I1> record = new StreamRecord<>(value);
    twoInput.setKeyContextElement1(record);
    twoInput.processElement1(record);
  }

  void processElement2(I2 value) throws Exception {
    StreamRecord<I2> record = new StreamRecord<>(value);
    twoInput.setKeyContextElement2(record);
    twoInput.processElement2(record);
  }

  /** 입력 2(CDC)는 언제나 유휴다. 워터마크는 입력 1(이벤트)에서만 온다. */
  void markSecondInputIdle() throws Exception {
    twoInput.processWatermarkStatus2(WatermarkStatus.IDLE);
  }

  void processWatermark1(long timestamp) throws Exception {
    twoInput.processWatermark1(new Watermark(timestamp));
  }

  /** 그 이름의 상태를 가진 키의 수. */
  long keysWithState(String state) throws Exception {
    return ((AbstractStreamOperator<?>) operator)
        .getKeyedStateBackend()
        .getKeys(state, VoidNamespace.INSTANCE)
        .count();
  }
}
