# streaming

Kafka의 이벤트를 Iceberg 테이블로 옮기는 Flink 잡을 둔다. [tidelake-data/platform](https://github.com/tidelake-data/platform)의 스트림 처리 부분이다. Flink 2.3.1, Java 17이고 Spring은 쓰지 않는다.

```
Kafka ──→ bronze-behavior ──→ silver-behavior ──→ gold-behavior ──┬→ Iceberg gold 테이블 3개
              │ 원본 그대로       │ 거르고 중복 제거     │ 집계       └→ ClickHouse(같은 행)
              └→ 격리 토픽        └→ 격리 토픽

Kafka(원천 DB의 변경) ──→ cdc-tables ──┬→ Iceberg bronze.cdc_<테이블>(레코드마다 한 행)
                                      └→ Iceberg silver.<테이블>(기본 키마다 한 행)
```

## 잡

| 잡 | 읽는 곳 | 쓰는 곳 | 하는 일 |
| --- | --- | --- | --- |
| `bronze-behavior` | Kafka `commerce.behavior.v1` | `bronze.behavior_events` | 값을 바꾸지 않고 그대로 쌓는다. 읽지 못한 메시지는 격리 토픽으로 보내고 계속 돈다 |
| `silver-behavior` | `bronze.behavior_events` | `silver.behavior_events` | 규칙 위반, 지연, 미래 시각, 모르는 이벤트 종류를 사유와 함께 격리하고 중복을 거른다 |
| `cdc-tables` | Kafka `commerce.cdc.<테이블>.v1`(상품, 회원, 주문) | `bronze.cdc_<테이블>`, `silver.<테이블>` | 원천 테이블의 삽입·수정·삭제를 받아 bronze에는 레코드마다 한 행을 쌓고, silver에는 기본 키마다 최신 값 하나를 둔다. 다시 온 옛 변경은 위치 값(LSN)으로 걸러 낸다. 테이블은 계약(`sources.toml`)에서 읽는다 |
| `gold-behavior` | `silver.behavior_events` | `gold`의 세 테이블 | 1분 구간의 종류·플랫폼별 건수, 상품별 활동, 세션 요약을 집계한다. 같은 행을 Iceberg와 ClickHouse로 보낸다 |

설계에서 지키는 것은 다음과 같다.

- **다시 읽어도 결과가 같다**: silver의 격리 판정은 그 이벤트의 값만 쓰고 처리 시각이나 워터마크를 쓰지 않는다. gold의 값은 더하기와 최솟값·최댓값만 써서 도착 순서와 무관하다.
- **장애 뒤에도 결과가 같다**: 체크포인트는 10초 간격이고 상태는 S3에 둔다. TaskManager나 JobManager를 지워도 건수와 값이 같다는 것을 메인 레포의 복구 검증이 확인한다.
- **스키마와 테이블 모양은 계약에서 온다**: 빌드 때 `contracts.lock`의 커밋에서 스키마와 `tables.toml`을 받아 테이블 컬럼과 키를 만든다. 손으로 정의하지 않는다.
- **쏠림에 대비한다**: gold의 구간 집계는 키에 분산 번호를 붙여 두 단계로 묶는다.

## 빌드

JDK 21과 Docker가 필요하다(컴파일러는 JDK 21로 돌고 결과물은 Java 17이다). [contracts](https://github.com/tidelake-data/contracts) 레포가 옆 폴더(`../contracts`)에 있어야 한다. 다른 곳이면 `CONTRACTS_DIR`로 알린다.

```bash
./gradlew check            # 포맷 검사, Error Prone, 테스트, 커버리지 하한(줄·분기 85%), 의존 방향
./gradlew shadowJar        # 배포용 jar (jobs/<잡>/build/libs/)
docker build --tag streaming:local .
```

`main`에 머지하면 `image` 워크플로가 이미지를 빌드해 로컬 클러스터 안의 저장소에 `tidelake/streaming:<커밋>`으로 올린다. 클러스터에 배포할 커밋은 [infra](https://github.com/tidelake-data/infra)의 `environments/local/images.yaml`이 정한다.

## 구조

| 경로 | 내용 |
| --- | --- |
| `jobs/<잡>/` | 잡 하나. `rule/`은 Flink를 모르는 판정·변환 로직, `function/`은 Flink 연산자 |
| `libs/serialization/` | 계약 스키마, 레지스트리 전송 형식의 읽기·쓰기, 격리 레코드 |
| `libs/connectors/` | Kafka·카탈로그·ClickHouse 접속과 sink, 계약에서 테이블 만들기 |
| `buildSrc/`, `gradle/libs.versions.toml` | 공통 빌드 규칙과 의존성 버전 |
| `contracts.lock` | 맞추는 `contracts`의 버전과 커밋 |
| `Dockerfile` | 잡 이미지. 잡마다 jar 하나가 `/opt/flink/usrlib/`에 들어간다 |

요구사항과 현재 동작은 메인 레포의 `docs/capabilities/`([BRONZE](https://github.com/tidelake-data/platform/blob/main/docs/capabilities/BRONZE.md), [SILVER](https://github.com/tidelake-data/platform/blob/main/docs/capabilities/SILVER.md), [GOLD](https://github.com/tidelake-data/platform/blob/main/docs/capabilities/GOLD.md))에, 작업 규칙은 이 레포의 `CLAUDE.md`에 있다.
