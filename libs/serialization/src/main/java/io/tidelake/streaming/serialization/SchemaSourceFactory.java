package io.tidelake.streaming.serialization;

import java.io.Serializable;

/** 작업 노드에서 {@link SchemaSource}를 만든다. 레지스트리 클라이언트는 직렬화할 수 없어 연산자가 이것을 들고 간다. */
@FunctionalInterface
public interface SchemaSourceFactory extends Serializable {
  SchemaSource open();
}
