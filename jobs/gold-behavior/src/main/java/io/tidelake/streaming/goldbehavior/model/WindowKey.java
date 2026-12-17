package io.tidelake.streaming.goldbehavior.model;

/** 구간에 묶인 키. 구간의 시작으로 그 키의 상태를 지울 때를 정한다. */
public interface WindowKey {
  long windowStartMs();
}
