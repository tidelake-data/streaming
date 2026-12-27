package io.tidelake.streaming.goldbehavior.model;

/** gold.category_activity_1m의 키: 구간의 시작(UTC 밀리초), 그 시각의 상품 카테고리. */
public record CategoryKey(long windowStartMs, String category) implements WindowKey {}
