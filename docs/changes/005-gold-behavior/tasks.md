---
spec: 005   # 메인 레포 docs/changes/005-gold-behavior/spec.md
repo: streaming
---

# 005 작업 목록 (streaming)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | SILVER-R9 | `jobs/silver-behavior`의 `SilverSchemaTest`, `SilverBehaviorTopologyTest`의 `[SILVER-R9]`(silver의 `kafka_timestamp`가 bronze의 그 행과 같다) | 대기 |
| T2 | GOLD-R2, R3, R4 | `jobs/gold-behavior`의 `rule/` 단위 테스트(세 집계의 누적과 합치기) | 대기 |
| T3 | GOLD-R13 | `rule/GoldSchemaTest`(계약에서 Iceberg 컬럼과 키), `libs/connectors`의 ClickHouse 테이블 정의 테스트(같은 컬럼, `ReplacingMergeTree(event_count)`) | 대기 |
| T4 | GOLD-R5, R6 | 내보내기 연산자의 테스트 하네스 테스트(워터마크 없이 주기 뒤에 값, 같은 키는 최신 값 하나) | 대기 |
| T5 | GOLD-R8 | 집계 연산자의 테스트 하네스 테스트(구간과 세션의 상태 삭제, 지워진 뒤의 이벤트는 버리고 센다) | 대기 |
| T6 | GOLD-R1, R7 | 토폴로지 통합 테스트(미니 클러스터, 로컬 카탈로그, 가짜 ClickHouse sink). 순서를 바꾼 세 실행의 최종 값이 같다 | 대기 |
| T7 | GOLD-R9 | 쏠림 통합 테스트(병렬도 4, 상품 하나 50%, 1차 집계의 작업별 입력 건수) | 대기 |
| T8 | GOLD-R10 | 복구 테스트(체크포인트 뒤 실패, 다시 시작) | 대기 |
| T9 | GOLD-R1 | 이미지에 jar 셋, `.env.example`, `CLAUDE.md` | 대기 |

T2 전에 `contracts.lock`을 0.3.0의 커밋으로 올린다.
T3과 T6을 시작할 때 메인 설계의 "구현 전에 실측으로 확인할 것" 가운데 커넥터의 Flink 2.3.1 동작, 로컬 CA 신뢰, upsert의 같은 키 여러 번 고치기를 먼저 확인한다. 안 되면 멈추고 설계를 고친다.

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다(실제 클러스터의 검증은 메인 레포 e2e의 GOLD-R11, R12)
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
