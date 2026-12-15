package io.tidelake.streaming.bronzebehavior.model;

import java.time.Instant;

/** 메시지가 Kafka의 어디에 언제 기록됐는지. 원본으로 되짚어 갈 때 쓴다(BRONZE-R2). */
public record KafkaPosition(int partition, long offset, Instant timestamp) {}
