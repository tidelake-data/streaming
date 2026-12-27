package io.tidelake.streaming.goldbehavior.model;

/**
 * 한 시각의 이벤트·주문을 상품 정보 없이 센 값. 가격을 곱하기 전이라 판이 바뀌어도 그대로 다시 쓴다(결합 버퍼의 값).
 *
 * @param addQuantity 담은 수량의 합. 담은 금액은 여기에 그 시각의 가격을 곱한다
 * @param events 이벤트 수
 * @param orders 집계에 든 주문 수
 * @param orderAmount 집계에 든 주문의 amount 합
 */
public record Units(
    long views,
    long clicks,
    long addsToCart,
    long addQuantity,
    long events,
    long orders,
    long orderAmount) {}
