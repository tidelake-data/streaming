---
spec: 014   # 메인 레포 docs/changes/014-product-enrichment/spec.md
repo: streaming
---

# 014 작업 목록 (streaming)

이 파일은 작업하는 레포의 `docs/changes/014-product-enrichment/tasks.md`에 둔다. 작업 목록과 상태만 적는다.
작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T0 | - | `contracts.lock`을 0.7.0(`5ebec3e`)으로 올린다 | 완료 |
| T1 | ENRICH-R10 | `libs/serialization/.../ContractTablesTest::[ENRICH-R10] …`(`version` 읽기, 기본값 `event_count`) | 완료 |
| T2 | ENRICH-R1 | `jobs/gold-behavior/.../rule/GoldSchemaTest::[ENRICH-R1] …`, `function/GoldRowsTest::[ENRICH-R1] …` | 완료 |
| T3 | ENRICH-R2, R3 | `rule/ProductVersionsTest`, `function/CdcRowsTest` | 완료 |
| T4 | ENRICH-R4, R5 | `rule/CategoryActivityTest`, `rule/OrderFactsTest` | 완료 |
| T5 | ENRICH-R6~R9 | `function/ProductJoinFunctionTest`(연산자 하네스), `function/CdcWatermarksTest` | 완료 |
| T6 | ENRICH-R10 | `function/EmittedAtTest`, `GoldBehaviorEnrichTopologyTest::[ENRICH-R10] …` | 완료 |
| T7 | ENRICH-R1, R4~R6, R13 | `GoldBehaviorEnrichTopologyTest`(미니 클러스터) | 완료 |
| T8 | ENRICH-R11 | `function/ReplicateVersionsTest`, `GoldBehaviorSkewTest::[ENRICH-R11] …` | 완료 |
| T9 | ENRICH-R12, R7 | `GoldBehaviorEnrichRecoveryTest`(실제 Iceberg source, 체크포인트 뒤 실패) | 완료 |
| T10 | ENRICH-R7 | 설정 `CORRECTION_SECONDS`(`GoldBehaviorConfigTest`), `.env.example`, `CLAUDE.md`, README | 완료 |

## 마무리

- [x] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
