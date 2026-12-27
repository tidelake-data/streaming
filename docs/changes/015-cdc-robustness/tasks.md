---
spec: 015   # 메인 레포 docs/changes/015-cdc-robustness/spec.md
repo: streaming
---

# 015 작업 목록 (streaming)

이 파일은 작업하는 레포의 `docs/changes/015-cdc-robustness/tasks.md`에 둔다. 작업 목록과 상태만 적는다.
작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T0 | - | `contracts.lock`을 0.6.0(`ac654eb`)으로 올리고 기존 테스트 통과 | 완료 |
| T1 | CDCOPS-R2 | `jobs/cdc-tables/.../rule/ChangeRulesTest` | 완료 |
| T2 | CDCOPS-R1 | `jobs/cdc-tables/.../CdcTablesTopologyTest::[CDCOPS-R1] …` | 완료 |
| T3 | CDCOPS-R2 | `jobs/cdc-tables/.../CdcTablesTopologyTest::[CDCOPS-R2] …` | 완료 |
| T4 | BRONZE-R10 | `jobs/cdc-tables/.../CdcTablesTopologyTest::[BRONZE-R10] …`(격리하지 않은 것만 bronze에) | 완료 |
| T5 | CDCOPS-R7 | `libs/connectors/.../IcebergTablesTest::[CDCOPS-R7] …`, `CdcTablesTopologyTest::[CDCOPS-R7] …` | 완료 |
| T6 | - | 설정 `KAFKA_DLQ_TOPIC`(`CdcTablesConfigTest`), `.env.example` | 완료 |

## 마무리

- [x] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
