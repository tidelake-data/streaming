# 012 CDC 한 줄 관통: streaming 작업

spec과 design은 메인 레포 `docs/changes/012-cdc-walking-skeleton/`에 있다.

| # | 작업 | 요구사항 | 통과할 테스트 | 상태 |
| --- | --- | --- | --- | --- |
| 1 | 계약 0.4.0으로 올리고 변경 레코드 스키마를 싣는다 | CDC-R7 | `ProductChangesTest` | 완료 |
| 2 | 해독과 상품별 순서 판정 | CDC-R7 | `LatestChangeFunctionTest` | 완료 |
| 3 | 토폴로지(키로 고쳐 쓰기와 삭제, 재시작) | CDC-R7 | `SilverProductsTopologyTest` | 완료 |
| 4 | 진입점, 설정, 이미지에 jar 추가 | CDC-R7 | `SilverProductsConfigTest`, 메인 레포 `e2e/` | 완료 |
