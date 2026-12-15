package io.tidelake.streaming.silverbehavior.rule;

/** 이벤트 한 건의 판정. 걸러 낸 것은 예외가 아니라 값으로 돌려준다. */
public sealed interface Verdict {
  Verdict ACCEPTED = new Accepted();

  record Accepted() implements Verdict {}

  /** silver에 넣지 않는다. reason은 사유 코드, detail은 사람이 읽을 설명이다. */
  record Quarantined(String reason, String detail) implements Verdict {}
}
