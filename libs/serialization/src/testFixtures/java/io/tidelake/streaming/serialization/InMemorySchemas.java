package io.tidelake.streaming.serialization;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import org.apache.avro.Schema;

/**
 * 레지스트리 대신 쓰는 가짜. 행동 이벤트 스키마는 1번, 격리 레코드 스키마는 2번, 잡보다 새 버전의 행동 이벤트 스키마({@link NewerContract})는 3번으로
 * 등록돼 있다고 본다. 원천 테이블의 변경 레코드 스키마는 상품 4번, 회원 5번, 주문 6번이다.
 *
 * <p>{@link #UNREACHABLE_ID}를 물으면 레지스트리에 닿지 못한 것처럼 예외를 던진다.
 */
public final class InMemorySchemas implements SchemaSource {
  public static final int BEHAVIOR_ID = 1;
  public static final int QUARANTINE_ID = 2;
  public static final int NEWER_BEHAVIOR_ID = 3;
  public static final int PRODUCT_CHANGE_ID = 4;
  public static final int CUSTOMER_CHANGE_ID = 5;
  public static final int ORDER_CHANGE_ID = 6;
  public static final int UNREACHABLE_ID = 500;
  public static final String QUARANTINE_SUBJECT = "commerce.behavior.dlq.v1-value";

  private final Map<Integer, Schema> byId =
      Map.of(
          BEHAVIOR_ID, ContractSchemas.userBehaviorEvent(),
          QUARANTINE_ID, ContractSchemas.quarantinedRecord(),
          NEWER_BEHAVIOR_ID, NewerContract.schema(),
          PRODUCT_CHANGE_ID, ContractSchemas.productChange(),
          CUSTOMER_CHANGE_ID, ContractSources.source("commerce.public.customers").schema(),
          ORDER_CHANGE_ID, ContractSources.source("commerce.public.orders").schema());

  /** 연산자에 넘길 팩토리. 직렬화돼 작업 노드로 간다. */
  public static SchemaSourceFactory factory() {
    return InMemorySchemas::new;
  }

  @Override
  public Optional<Schema> byId(int id) throws IOException {
    if (id == UNREACHABLE_ID) {
      throw new IOException("registry unreachable");
    }
    return Optional.ofNullable(byId.get(id));
  }

  @Override
  public int idOf(String subject, Schema schema) throws IOException {
    if (QUARANTINE_SUBJECT.equals(subject) && schema.equals(byId.get(QUARANTINE_ID))) {
      return QUARANTINE_ID;
    }
    throw new IOException("schema not registered under " + subject);
  }
}
