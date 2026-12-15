---
spec: 004   # 메인 레포 docs/changes/004-silver-behavior/spec.md
repo: streaming
---

# 004 작업 목록 (streaming)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INGEST-R12, BRONZE-R6 | `libs/serialization`의 `ConfluentWireTest`, `QuarantineRecordsTest`, `libs/connectors`의 `DlqSinkTest`, `BronzeBehaviorTopologyTest`의 `[BRONZE-R6]` | 완료 |
| T2 | SILVER-R4, R5 | `jobs/silver-behavior`의 `rule/` 단위 테스트 | 완료 |
| T3 | SILVER-R2, R6 | 중복 판정 연산자의 테스트 하네스 테스트 | 완료 |
| T4 | SILVER-R1, R3 | 토폴로지 통합 테스트(미니 클러스터, 로컬 카탈로그) | 완료 |
| T5 | SILVER-R7 | 복구 테스트(체크포인트 뒤 실패, 다시 시작). 메인 설계의 "다시 시작했을 때 읽던 위치에서 이어 가는지"를 여기서 확인한다 | 완료 |
| T6 | SILVER-R1 | 이미지에 jar 둘, `.env.example`, `CLAUDE.md` | 완료 |

## 마무리

- [x] 이 레포의 작업이 모두 끝났다(실제 클러스터의 검증은 메인 레포 e2e의 SILVER-R8)
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
