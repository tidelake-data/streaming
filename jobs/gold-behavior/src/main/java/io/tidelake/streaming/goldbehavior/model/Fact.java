package io.tidelake.streaming.goldbehavior.model;

/**
 * 결합 연산자의 입력 1: 상품 정보를 붙일 이벤트나 주문 레코드.
 *
 * <p>이벤트는 units가 있고 order가 null이다. 주문은 order가 있고 units가 null이다(주문의 몫은 앞서 반영한 레코드에 따라 달라 결합 연산자가
 * 정한다).
 *
 * @param bucket 분산 번호. 이벤트는 event_id, 주문은 order_id에서 만든다(ENRICHOPS-R2)
 * @param atUs 상품 정보를 고를 시각(이벤트는 occurred_at, 주문은 ordered_at, UTC 마이크로초)
 */
public record Fact(String productId, int bucket, long atUs, Units units, OrderChange order) {}
