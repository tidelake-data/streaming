# streaming

Kafka의 이벤트를 Iceberg 테이블로 옮기고(bronze) 믿고 쓸 수 있게 거르고(silver) 지표로 집계하는(gold) Flink 잡을 둔다. 순수 Java이고 Spring은 쓰지 않는다.
요구사항과 추적 색인은 메인 레포(`../../docs/capabilities/`, `../../docs/trace/`의 `BRONZE`, `SILVER`, `GOLD`)에 있다.

## 구조

| 경로 | 내용 |
| --- | --- |
| `gradle/libs.versions.toml` | 의존성 버전(한 곳) |
| `buildSrc/` | 모든 모듈의 공통 빌드 규칙: Java 버전, 포맷, Error Prone, 테스트, 커버리지 하한 |
| `libs/serialization/` | 계약 스키마와 테이블 정의(`tables.toml`, 빌드 때 받는다), 레지스트리 전송 형식의 읽기·쓰기, 격리 레코드, 레지스트리 조회. 테스트 픽스처로 계약의 예시와 가짜 레지스트리를 내준다 |
| `libs/connectors/` | Kafka·카탈로그 접속 설정, 격리 토픽(DLQ) sink, 계약에서 테이블 컬럼 만들기, 테이블 준비, 계약에서 ClickHouse 테이블 문장과 행 만들기, ClickHouse 테이블 준비와 sink |
| `jobs/bronze-behavior/` | 행동 이벤트를 `bronze.behavior_events`에 그대로 쌓는 잡. 읽지 못한 메시지는 격리 토픽으로 보낸다 |
| `jobs/silver-behavior/` | `bronze.behavior_events`를 이어 읽어 규칙 위반과 지연을 격리하고 중복을 걸러 `silver.behavior_events`에 쌓는 잡 |
| `jobs/cdc-tables/` | 원천 테이블(상품, 회원, 주문)의 변경 토픽을 읽어 `bronze.cdc_<테이블>`에 레코드마다 한 행을 쌓고 `silver.<테이블>`에 기본 키마다 최신 값 하나를 두는 잡. 테이블은 계약의 `sources.toml`에서 읽는다(메인 레포 `CDC`, `BRONZE`). 해독할 수 없거나 규칙(`rule/ChangeRules`)을 어긴 레코드는 bronze와 silver에 넣지 않고 원본 바이트와 함께 `commerce.cdc.dlq.v1`로 격리한다. 시작할 때 계약에 더해진 null 허용 컬럼을 두 테이블에 더한다(`CDCOPS`) |
| `jobs/gold-behavior/` | `silver.behavior_events`를 이어 읽어 `gold`의 세 테이블(종류·플랫폼별 건수, 상품별 활동, 세션 요약)을 집계하는 잡. 같은 행을 Iceberg와 ClickHouse로 보낸다. 넷째 갈래(`CategoryActivityTopology`)는 `bronze.cdc_products`, `bronze.cdc_orders`도 이어 읽어 이벤트·주문에 그 시각의 상품 판을 붙이고 `gold.category_activity_1m`을 만든다(메인 레포 `ENRICH`) |
| `jobs/<잡>/…/rule/` | Flink를 모르는 판정·변환 로직 |
| `jobs/<잡>/…/function/` | Flink 연산자와 변환 어댑터 |
| `contracts.lock` | 맞추는 `contracts`의 버전과 커밋 |
| `Dockerfile` | 잡 이미지(Flink 2.3.1, Java 17). 잡마다 jar 하나가 `/opt/flink/usrlib/`에 들어간다. `main`의 커밋마다 `image` 워크플로가 self-hosted 러너에서 빌드해 클러스터 안의 저장소에 `localhost:8444/tidelake/streaming:<커밋>`으로 올린다(메인 레포 ADR-0010) |

## 명령

```bash
./gradlew check            # 포맷 검사, Error Prone, 테스트, 커버리지 하한(줄·분기 85%), 의존 방향
./gradlew spotlessApply    # 포맷 적용
./gradlew shadowJar        # 배포용 jar (jobs/<잡>/build/libs/)
docker build --tag streaming:local .
python3 .claude/harness/check.py   # 하네스 배포 파일이 고쳐지지 않았는지
```

`contracts` 레포가 옆 폴더(`../contracts`)에 있어야 빌드된다. 다른 곳이면 `CONTRACTS_DIR`로 알린다.
작업을 끝내기 전에 `./gradlew check`를 돌리고 결과를 그대로 보고한다.

## 이 레포의 규칙

공통 작업 규칙은 메인 레포 `CLAUDE.md`에, 구조와 Flink 규칙은 `.claude/rules/`에 있다. 여기에는 자주 틀리는 것만 적는다.

- **이벤트 형식을 손으로 정의하지 않는다.** 스키마는 빌드 때 `contracts.lock`의 커밋에서 받아 싣고(`libs/serialization`), 테이블 컬럼도 그 스키마에서 만든다(`rule/BronzeSchema`).
- **스키마를 등록하지 않는다.** 레지스트리는 조회만 한다(`SchemaSource`). Flink의 레지스트리 직렬화기는 쓰지 않는다(쓸 때 스키마를 등록한다).
- **읽지 못한 메시지는 격리하고, 레지스트리 장애는 격리하지 않는다.** 형식이 틀린 값은 `UNDECODABLE`로 격리 토픽에 보내고 잡은 계속 돈다. 레지스트리에 닿지 못한 것은 예외로 올려 잡이 다시 시작하게 한다.
- **bronze는 값을 바꾸지 않는다.** 정제, 중복 제거, 형 변환은 silver의 일이다.
- **silver의 격리 판정은 그 이벤트의 값만 쓴다.** 발생 시각(`occurred_at`)과 도착 시각(bronze의 `kafka_timestamp`)의 차이로 `LATE`, `FUTURE_TIMESTAMP`를 정한다. 워터마크나 처리 시각을 판정에 쓰지 않는다. bronze를 다시 읽어도 결과가 같아야 한다.
- **종류를 모르는 이벤트는 silver에서 격리한다.** 생산자가 잡보다 새 계약으로 보내면 새 `event_type`은 `UNKNOWN`으로 읽힌다. bronze는 멈추지 않고 그대로 쌓고, silver가 `UNKNOWN_EVENT_TYPE`으로 격리한다. bronze에는 잡이 아는 필드만 남으므로 계약을 올릴 때는 잡을 먼저 올린다. 새 계약의 메시지는 테스트 픽스처 `NewerContract`로 만든다.
- **워터마크는 도착 시각에서 만들고 상태를 지우는 데만 쓴다.** 발생 시각은 클라이언트가 보낸 값이라 워터마크에 쓰지 않는다(메인 레포 설계 004의 실측 결과).
- **잡끼리 서로 참조하지 않는다.** silver의 테스트는 bronze 잡의 코드가 아니라 `BronzeTableFixture`로, gold의 테스트는 `SilverTableFixture`로 앞 단계 테이블의 모양을 만든다. 앞 단계의 컬럼을 바꾸면 이 픽스처도 같이 본다.
- **gold의 값을 내는 때는 처리 시간이고 값 자체는 처리 시간과 무관하다.** 부분 합과 내보내기 주기는 언제 낼지만 정한다. 값은 더하기와 최솟값·최댓값만 쓴다(순서와 무관해야 한다). 워터마크는 상태를 지우는 데만 쓴다.
- **gold의 구간 집계는 두 단계다.** 1차는 키에 분산 번호(`event_id`에서 만든다)를 붙여 묶는다. 한 키에 몰리는 집계를 원래 키로 바로 묶지 않는다.
- **끝난 세션은 다시 열지 않는다.** 세션의 상태를 지울 때 그 번호를 기억 기간(기본 하루) 동안 남기고, 그동안 같은 번호로 온 이벤트는 집계에 넣지 않고 `expired` 지표로 센다. 새 행이 앞서 나간 행을 작은 값으로 덮어쓰면 Iceberg와 ClickHouse가 어긋나기 때문이다.
- **gold 테이블의 컬럼과 키는 계약(`tables.toml`)에서 만든다.** Iceberg는 키를 식별자 필드로 두고 고쳐 쓴다(쓰는 병렬도 1). `tables.toml`은 이 파일이 쓰는 모양만 읽으므로 계약에 새 모양의 줄이 생기면 `ContractTables`를 같이 고친다.
- **상품 정보는 이벤트 시각 기준으로 붙인다.** 시각 T의 판은 `bronze.cdc_products`의 삭제가 아닌 레코드 가운데 `updated_at` ≤ T이고 `source_lsn`이 가장 큰 것이다(`rule/ProductVersions`). 도착 순서에 기대지 않고, 판이 늦게 닿으면 보정 기간(`CORRECTION_SECONDS`, 기본 10분) 안에서 옛 카테고리의 몫을 빼고 새 카테고리에 더한다. 그래서 카테고리 테이블의 값은 줄 수 있다.
- **CDC 입력은 워터마크를 내지 않고 언제나 유휴다**(`function/CdcWatermarks`). 결합의 워터마크는 이벤트에서만 온다. CDC 입력이 워터마크를 내면 변경이 드문 동안 결합과 집계의 상태가 지워지지 않는다. silver source에 split이 없는 병렬 작업이 있으면 그 작업이 워터마크를 붙잡는다(지금 병렬도 1에서는 생기지 않는다).
- **`rule/`과 `model/`은 Flink와 Kafka를 모른다.** `ArchitectureTest`가 지킨다.
- **source, sink, 상태가 있는 연산자의 `uid`를 바꾸지 않는다.** 세이브포인트 복원이 그 값에 묶인다.
- **컴파일러는 JDK 21로 돌고 결과물은 Java 17이다.** Error Prone이 JDK 21을 요구하고 Flink 이미지는 Java 17이다. Java 17에 없는 API는 컴파일되지 않는다.
- **경고는 오류다.** 억제(`@SuppressWarnings`)는 가장 좁은 범위에 사유와 함께 둔다.
- **Kafka 클라이언트는 커넥터가 정한 버전만 쓴다.** 레지스트리 클라이언트가 끌고 오는 Confluent 판은 제외해 뒀다. 의존성을 추가할 때 jar에 다른 버전이 들어가지 않는지 본다.
- **신뢰할 CA는 JVM의 신뢰 저장소로 받는다.** 코드에 인증서 경로를 두지 않는다. 접속 정보는 환경변수로 받고(`.env.example`), 비밀값을 코드나 파일에 적지 않는다.
- **ClickHouse 전달은 적어도 한 번이다.** 커넥터가 정확히 한 번을 지원하지 않는다. 테이블이 `ReplacingMergeTree(<버전 컬럼>)`라 같은 행이 다시 가도 결과가 같고, 조회는 `FINAL`로 한다(메인 레포 ADR-0009). 버전 컬럼은 계약 `tables.toml`의 `version`이고 없으면 `event_count`다(`ContractTables`). 값이 줄 수 있는 `gold.category_activity_1m`은 내보낸 처리 시각 `emitted_at`이다(`function/EmittedAt`). 컬럼 타입은 테이블 문장과 행 변환이 같은 함수(`ClickHouseTables.columnType`)에서 받는다.
- 진입점(`*Main`)과 레지스트리 어댑터(`RegistrySchemas`), ClickHouse 어댑터(`ClickHouseSinks`)는 커버리지에서 뺐다. 실제 클러스터에서 메인 레포의 e2e가 검증한다. 판정 로직을 여기에 넣지 않는다.
- `.harness.lock`에 적힌 파일(`.claude/`, `CONSTRAINTS.md`, CI 워크플로, `lefthook.yml`)은 메인 레포에서 배포된 것이다. 여기서 고치지 않는다.
