package io.tidelake.streaming.goldbehavior.model;

/**
 * 결합 연산자가 내는 몫: 구간과 카테고리의 키, 부호가 있는 합. 판이 바뀌면 옛 키에 빼는 몫이 나간다(ENRICH-R6).
 *
 * @param bucket 1차 집계의 분산 번호. 결합 연산자의 키에서 그대로 받는다
 */
public record Attribution(CategoryKey key, int bucket, CategorySum sum) {}
