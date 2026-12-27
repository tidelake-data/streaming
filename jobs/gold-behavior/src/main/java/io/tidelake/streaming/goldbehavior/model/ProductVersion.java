package io.tidelake.streaming.goldbehavior.model;

/**
 * 상품의 판 하나: bronze.cdc_products의 삭제가 아닌 레코드 하나(ENRICH-R2).
 *
 * @param sourceLsn 원천 트랜잭션 로그의 위치. 같은 시각에 맞는 판이 여럿이면 큰 쪽이 그 시각의 판이다
 * @param startUs 판의 시작 시각(updated_at, UTC 마이크로초)
 * @param price 가격(원 단위 정수)
 */
public record ProductVersion(long sourceLsn, long startUs, String category, long price) {}
