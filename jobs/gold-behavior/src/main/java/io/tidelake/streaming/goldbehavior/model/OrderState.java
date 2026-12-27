package io.tidelake.streaming.goldbehavior.model;

/**
 * 결합 연산자가 주문마다 기억하는 값. 다음 레코드가 오면 앞서 든 몫을 빼는 데 쓴다.
 *
 * @param sourceLsn 반영한 레코드의 위치
 * @param atUs 주문 시각(ordered_at, UTC 마이크로초)
 * @param counted 집계에 들었는지
 * @param amount 집계에 든 금액. 들지 않았으면 의미가 없다
 */
public record OrderState(long sourceLsn, long atUs, boolean counted, long amount) {}
