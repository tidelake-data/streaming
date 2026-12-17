package io.tidelake.streaming.goldbehavior.model;

/** gold.behavior_counts_1m의 키: 구간의 시작(UTC 밀리초), 행동 종류, 플랫폼. */
public record CountKey(long windowStartMs, String eventType, String platform)
    implements WindowKey {}
