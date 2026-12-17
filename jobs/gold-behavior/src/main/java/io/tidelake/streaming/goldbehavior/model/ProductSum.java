package io.tidelake.streaming.goldbehavior.model;

/**
 * 구간 하나에서 상품 하나가 받은 행동의 합. gold.product_activity_1m의 값 컬럼과 같다.
 *
 * @param eventCount 반영된 이벤트 수. 네 종류 밖의 행동도 센다
 */
public record ProductSum(
    long viewCount,
    long clickCount,
    long addToCartCount,
    long removeFromCartCount,
    long addQuantity,
    long removeQuantity,
    long eventCount) {}
