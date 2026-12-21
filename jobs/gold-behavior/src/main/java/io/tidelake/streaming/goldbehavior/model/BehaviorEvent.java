package io.tidelake.streaming.goldbehavior.model;

/**
 * silver의 행에서 집계에 쓰는 값만 꺼낸 것. 시각은 UTC 밀리초다.
 *
 * @param eventId 이벤트 식별자. 쏠림을 풀 분산 번호를 여기서 만든다
 * @param eventType 행동 종류(VIEW, CLICK 등)
 * @param platform 플랫폼(WEB, IOS 등)
 * @param productId 상품. 상품과 무관한 행동은 null이다
 * @param quantity 수량. 담기와 빼기에만 있다
 * @param sessionId 세션(한 번의 방문)
 * @param occurredAtMs 발생 시각. 구간과 세션의 시각을 여기서 정한다
 * @param arrivedAtMs 도착 시각(silver의 kafka_timestamp). 상태를 지우는 때를 여기서 정한다
 */
public record BehaviorEvent(
    String eventId,
    String eventType,
    String platform,
    String productId,
    Integer quantity,
    String sessionId,
    long occurredAtMs,
    long arrivedAtMs) {}
