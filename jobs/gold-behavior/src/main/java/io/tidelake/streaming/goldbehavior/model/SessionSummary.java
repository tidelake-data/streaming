package io.tidelake.streaming.goldbehavior.model;

/**
 * 세션 하나의 요약. gold.session_funnel의 값 컬럼과 같다. 시각은 발생 시각(UTC 밀리초)이다.
 *
 * @param firstViewAtMs 처음 조회한 시각. 조회가 없으면 null이다
 * @param firstClickAtMs 처음 클릭한 시각. 클릭이 없으면 null이다
 * @param firstAddToCartAtMs 처음 담은 시각. 담기가 없으면 null이다
 */
public record SessionSummary(
    long eventCount,
    long firstEventAtMs,
    long lastEventAtMs,
    Long firstViewAtMs,
    Long firstClickAtMs,
    Long firstAddToCartAtMs) {}
