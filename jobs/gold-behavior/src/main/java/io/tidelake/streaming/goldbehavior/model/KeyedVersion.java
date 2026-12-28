package io.tidelake.streaming.goldbehavior.model;

/**
 * 결합 연산자의 키(상품, 분산 번호)로 보내는 판. 판은 분산 번호마다 하나씩 복제된다(ENRICHOPS-R2).
 *
 * @param bucket 이 복제본이 가는 분산 번호
 */
public record KeyedVersion(String productId, int bucket, ProductVersion version) {}
