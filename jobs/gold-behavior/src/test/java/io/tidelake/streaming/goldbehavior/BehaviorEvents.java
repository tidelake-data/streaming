package io.tidelake.streaming.goldbehavior;

import io.tidelake.streaming.goldbehavior.model.BehaviorEvent;
import java.time.Instant;

/** 테스트 입력을 만든다. 테스트는 달라지는 값만 넘긴다. */
public final class BehaviorEvents {
  public static final Instant NOON = Instant.parse("2026-12-15T12:00:00Z");

  private static int sequence;

  private BehaviorEvents() {}

  /** 발생한 지 1초 뒤에 도착한 WEB 이벤트. event_id는 만들 때마다 다르다. */
  public static BehaviorEvent event(
      String eventType, String productId, Integer quantity, String sessionId, Instant occurredAt) {
    return new BehaviorEvent(
        "event-" + sequence++,
        eventType,
        "WEB",
        productId,
        quantity,
        sessionId,
        occurredAt.toEpochMilli(),
        occurredAt.plusSeconds(1).toEpochMilli());
  }

  public static BehaviorEvent view(String productId, String sessionId, Instant occurredAt) {
    return event("VIEW", productId, null, sessionId, occurredAt);
  }

  public static BehaviorEvent click(String productId, String sessionId, Instant occurredAt) {
    return event("CLICK", productId, null, sessionId, occurredAt);
  }

  public static BehaviorEvent addToCart(
      String productId, int quantity, String sessionId, Instant occurredAt) {
    return event("ADD_TO_CART", productId, quantity, sessionId, occurredAt);
  }

  public static BehaviorEvent removeFromCart(
      String productId, int quantity, String sessionId, Instant occurredAt) {
    return event("REMOVE_FROM_CART", productId, quantity, sessionId, occurredAt);
  }

  /** 같은 이벤트가 다른 때에 도착한 것. */
  public static BehaviorEvent arrivedAt(BehaviorEvent event, Instant arrivedAt) {
    return new BehaviorEvent(
        event.eventId(),
        event.eventType(),
        event.platform(),
        event.productId(),
        event.quantity(),
        event.sessionId(),
        event.occurredAtMs(),
        arrivedAt.toEpochMilli());
  }

  public static BehaviorEvent onPlatform(BehaviorEvent event, String platform) {
    return new BehaviorEvent(
        event.eventId(),
        event.eventType(),
        platform,
        event.productId(),
        event.quantity(),
        event.sessionId(),
        event.occurredAtMs(),
        event.arrivedAtMs());
  }
}
