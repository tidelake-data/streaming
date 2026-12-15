package io.tidelake.streaming.serialization;

import java.time.Instant;

/** 메시지가 Kafka의 어디에 언제 기록됐는지. 격리한 메시지의 원본을 되짚을 때 쓴다(INGEST-R12). */
public record SourcePosition(String topic, int partition, long offset, Instant timestamp) {}
