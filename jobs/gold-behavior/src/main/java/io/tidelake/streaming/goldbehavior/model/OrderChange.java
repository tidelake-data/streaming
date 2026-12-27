package io.tidelake.streaming.goldbehavior.model;

/**
 * 주문 레코드 하나에서 결합에 쓰는 값(ENRICH-R5).
 *
 * @param sourceLsn 원천 트랜잭션 로그의 위치. 반영한 값 이하인 레코드는 버린다
 * @param counted 삭제가 아니고 상태가 CANCELLED가 아니어서 집계에 드는지
 * @param amount 주문 금액(원 단위 정수)
 */
public record OrderChange(String orderId, long sourceLsn, boolean counted, long amount) {}
