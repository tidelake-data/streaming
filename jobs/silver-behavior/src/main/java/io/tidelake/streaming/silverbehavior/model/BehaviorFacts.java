package io.tidelake.streaming.silverbehavior.model;

import java.time.Instant;

/**
 * 규칙 판정에 필요한 이벤트의 값. productId와 quantity는 없으면 null이다(계약에서 없을 수 있는 필드).
 *
 * @param occurredAt 행동이 일어난 시각(클라이언트가 보낸 값)
 * @param arrivedAt 브로커가 받은 시각(bronze의 kafka_timestamp)
 */
public record BehaviorFacts(
    String eventType, String productId, Integer quantity, Instant occurredAt, Instant arrivedAt) {}
