---
spec: 007   # 메인 레포 docs/changes/007-image-registry/spec.md
repo: streaming
---

# 007 작업 목록 (streaming)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INFRA-R16 | `image` 워크플로가 self-hosted 러너에서 돌아 `localhost:8444/tidelake/streaming:<커밋>`을 올린다. `actionlint`가 통과하고, `main`의 커밋 하나로 실제 실행해 그 태그가 저장소에 있다 | 대기 |

`image.yml`은 메인 레포의 하네스가 배포하는 파일이다. 메인 레포에서 고쳐 `sync`로 받는다. 여기서 직접 고치지 않는다.
T1은 `infra`의 T3(저장소와 계정)이 끝난 뒤에 한다. 러너 등록과 레포 설정(외부 기여자의 PR 워크플로는 승인 뒤 실행)은 메인 레포 ADR-0010의 범위를 따르고, 하기 전에 사용자 확인을 받는다.

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다(`CLAUDE.md`의 이미지 설명 포함)
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
