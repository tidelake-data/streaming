package io.tidelake.streaming.goldbehavior.rule;

/** 한 키에 몰린 이벤트를 여러 묶음으로 나누는 분산 번호(GOLD-R9). */
public final class Skew {
  private Skew() {}

  /**
   * 이벤트의 분산 번호(0 이상 buckets 미만). 같은 event_id는 언제나 같은 번호다.
   *
   * <p>키(상품 등)가 아니라 event_id에서 만든다. 상품 하나의 이벤트가 번호마다 고르게 나뉘어야 하기 때문이다.
   */
  public static int bucketOf(String eventId, int buckets) {
    // String.hashCode는 번호가 이어지는 식별자에서 아래 비트가 고르지 않다. 비트를 섞은 뒤 나눈다.
    int hash = eventId.hashCode();
    hash ^= hash >>> 16;
    hash *= 0x85ebca6b;
    hash ^= hash >>> 13;
    hash *= 0xc2b2ae35;
    hash ^= hash >>> 16;
    return Math.floorMod(hash, buckets);
  }
}
