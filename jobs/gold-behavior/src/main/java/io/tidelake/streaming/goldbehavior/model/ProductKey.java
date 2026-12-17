package io.tidelake.streaming.goldbehavior.model;

/** gold.product_activity_1m의 키: 구간의 시작(UTC 밀리초), 상품. */
public record ProductKey(long windowStartMs, String productId) implements WindowKey {}
