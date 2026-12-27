package io.tidelake.streaming.goldbehavior.model;

/**
 * 구간 하나에서 카테고리 하나가 받은 행동과 주문의 합. gold.category_activity_1m의 값 컬럼과 같다.
 *
 * <p>카테고리가 바뀌거나 주문이 취소되면 빼는 몫이 와서 값이 줄 수 있다(ENRICH-R6).
 *
 * @param addAmount 담은 수량 × 담은 시각의 가격의 합
 * @param eventCount 반영된 이벤트 수. 세 종류 밖의 행동도 센다
 * @param orderCount 취소되지 않은 주문 수
 * @param orderAmount 취소되지 않은 주문의 amount 합
 */
public record CategorySum(
    long viewCount,
    long clickCount,
    long addToCartCount,
    long addAmount,
    long eventCount,
    long orderCount,
    long orderAmount) {}
