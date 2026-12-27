# loadgen

커머스 행동 이벤트(조회, 클릭, 장바구니)를 만들어 Kafka로 보내는 부하 생성기다. [tidelake-data/platform](https://github.com/tidelake-data/platform)의 파이프라인이 맞게 동작하는지를 건수와 값으로 대조할 수 있게, 입력이 같으면 같은 이벤트를 만든다.

```
loadgen ──→ Kafka(commerce.behavior.v1) ──→ Flink(bronze → silver → gold) ──→ Iceberg, ClickHouse
   └─ 기대 결과(expected.json) ────────────── 끝에서 끝 검증이 실제 결과와 대조 ──────┘
```

## 하는 일

- **재현할 수 있는 생성**: 시드, 건수, 기준 시각이 같으면 `event_id`와 발생 시각까지 같은 이벤트를 만든다.
- **결함 주입**: 중복, 순서 뒤바뀜, 규칙 위반, 해독할 수 없는 메시지를 지정한 비율로 섞는다. 특정 상품에 몰리는 쏠림과 늦게 도착하는 이벤트도 만든다.
- **기대 결과 계산**: 보낸 메시지에서 silver에 있어야 할 `event_id`, 사유별 격리 건수, gold 세 테이블의 키별 값을 계산해 파일로 남긴다.
- **속도 제한**: 초당 건수의 상한을 지켜 보낸다. 보내는 도중에 장애를 일으키는 검증에 쓴다.

메시지 키는 `user_id`여서 같은 사용자의 이벤트는 한 파티션에 순서대로 들어간다. 스키마는 등록하지 않고, 스키마 레지스트리에 등록된 최신 스키마로만 직렬화한다.

## 실행

Python 3.12 이상과 [uv](https://docs.astral.sh/uv/)가 필요하다. 접속 정보는 환경변수로 받는다(이름은 `.env.example`). 로컬 클러스터는 [infra](https://github.com/tidelake-data/infra)의 `up.sh`가 띄우고 접속 정보를 만들어 준다.

```bash
uv sync

# 1,000건을 보낸다
uv run python -m tidelake_loadgen --count 1000 --seed 1

# 결함과 쏠림, 늦은 이벤트를 섞고 기대 결과를 남긴다
uv run python -m tidelake_loadgen --count 10000 --duplicate-rate 0.05 --out-of-order-rate 0.1 \
  --violation-rate 0.02 --undecodable-rate 0.001 --skew-rate 0.5 --late-rate 0.05 \
  --expect-file expected.json

# 초당 250건을 넘지 않게 보낸다
uv run python -m tidelake_loadgen --count 30000 --rate 250
```

끝나면 `acked=<건수> failed=<건수>` 한 줄을 출력한다.

원천 DB(PostgreSQL)의 테이블 셋(`products`, `customers`, `orders`)에 삽입·수정·삭제를 만드는 명령은 따로 있다. 변경 데이터 수집(CDC) 경로의 입력이다. 시드가 같으면 같은 변경 열을 만들고, 이 실행이 넣은 행만 고치고 지운다. 주문은 넣는 시점에 있는 회원과 상품을 가리킨다.

```bash
# 테이블마다 변경 10,000건(기본 비율은 삽입 3, 수정 6, 삭제 1)
uv run python -m tidelake_loadgen.commerce --count 10000 --seed 1 --id-prefix run-1
```

끝나면 테이블마다 `<테이블> inserted=<건수> updated=<건수> deleted=<건수>` 한 줄씩 출력한다. 같은 접두사로 다시 실행하면 기본 키 오류로 멈추므로 실행마다 접두사를 바꾼다. `--rate 100`을 주면 테이블 셋을 합쳐 초당 100건을 넘지 않게 적용한다(변경을 만드는 도중의 장애 검증용).

CDC 경로의 견고성 검증에 쓰는 명령이 둘 더 있다.

```bash
# CDC 토픽 셋에 결함 레코드 20건(해독 불가, 알 수 없는 op, 위치 없음, 잘못된 시각)을 넣고 사유별 기대 건수를 남긴다.
# 계정은 cdc-fault(CDC_FAULT_KAFKA_*)다. 시드와 건수가 같으면 보낸 바이트와 파일이 같다
uv run python -m tidelake_loadgen.commerce.faults --count 20 --seed 7 --expect-file expected.json

# 원천 테이블에 계약에 없는 text 컬럼을 더하고 지운다. 계정은 migrator(COMMERCE_DB_MIGRATOR_*)다
uv run python -m tidelake_loadgen.commerce.schema add --table products --column note
uv run python -m tidelake_loadgen.commerce.schema drop --table products --column note
```

결함 레코드의 메시지 키는 `fault-<시드>-<번호>`다. CDC 토픽은 압축 토픽이라 키 없는 메시지를 받지 않는다.

이벤트에 그 시점의 상품 정보를 붙인 지표(`gold.category_activity_1m`)를 검증할 때는 세 명령을 잇는다.

```bash
# 1. 원천 변경을 적용하며 변경마다 종류, 키, 값, DB가 정한 시각을 한 줄씩 남긴다(적용할 때마다 바로 쓴다)
uv run python -m tidelake_loadgen.commerce --count 3000 --id-prefix run-7 --rate 60 \
  --history-file history.jsonl
# 2. 이력에 있는 상품을 목록으로 이벤트를 보내고, silver에 있어야 할 이벤트를 남긴다
uv run python -m tidelake_loadgen --count 10000 --base-time-ms 1797292800000 \
  --products-file products.txt --events-file events.jsonl --skew-rate 0.5 --late-rate 0.05
# 3. 두 파일에서 이벤트 시각 기준으로 상품 정보를 붙인 기대 행을 계산한다(결과 한 줄: rows=<행 수>)
uv run python -m tidelake_loadgen.enrich --events-file events.jsonl --history-file history.jsonl \
  --expect-file expected.json
```

- 이력 파일(`--history-file`): 한 줄에 JSON 하나다. 필드는 `table`, `kind`(`insert`·`update`·`delete`), `key`, `values`(키와 시각을 뺀 컬럼), `updated_at`, `ordered_at`이다. 시각은 DB가 `RETURNING`으로 돌려준 값을 UTC 기준 마이크로초 정수로 쓰고, 삭제 줄과 상품·회원 줄의 `ordered_at`은 `null`이다. 줄 순서는 적용(커밋) 순서다.
- 상품 목록(`--products-file`): 한 줄에 `product_id` 하나다. 빈 줄은 무시하고, 목록이 비어 있으면 보내지 않는다.
- 이벤트 파일(`--events-file`): 한 줄에 계약의 이벤트(`UserBehaviorEvent`) JSON 하나다. 중복으로 다시 보낸 것, 격리될 것, 해독할 수 없는 것은 빠진다.
- 기대 파일(`--expect-file`): `{"gold.category_activity_1m": [행, ...]}`이다. 행은 계약의 필드 순서이고 버전 컬럼 `emitted_at`은 뺀다. 모든 값이 0인 행은 없다. `--events-file`과 `--history-file`은 여러 번 줄 수 있고, 이력은 준 순서가 적용 순서다.

## 구조

| 경로 | 내용 |
| --- | --- |
| `src/tidelake_loadgen/behavior/generate.py` | 이벤트 생성(입출력, 시계, 전역 난수 없음) |
| `src/tidelake_loadgen/behavior/faults.py` | 결함 주입, 상품 쏠림, 늦은 이벤트 |
| `src/tidelake_loadgen/behavior/aggregate.py`, `expect.py` | 기대 결과 계산 |
| `src/tidelake_loadgen/behavior/send.py`, `io.py` | 전송 흐름, Kafka와 스키마 레지스트리 어댑터 |
| `src/tidelake_loadgen/behavior/contract.py` | 계약에서 생성한 타입(직접 고치지 않는다) |
| `src/tidelake_loadgen/commerce/generate.py`, `apply.py` | 원천 테이블 셋의 변경 생성과 적용, 이력 줄 만들기(입출력 없음) |
| `src/tidelake_loadgen/commerce/io.py` | 원천 DB(PostgreSQL) 어댑터 |
| `src/tidelake_loadgen/commerce/faults.py`, `faults_io.py` | CDC 토픽의 결함 레코드 생성(입출력 없음)과 Kafka 어댑터 |
| `src/tidelake_loadgen/commerce/schema.py` | 원천 테이블의 계약 밖 컬럼 추가·삭제 명령 |
| `src/tidelake_loadgen/commerce/contract.py` | 계약에서 생성한 변경 레코드 타입, 토픽, 컬럼(직접 고치지 않는다) |
| `src/tidelake_loadgen/history.py` | 원천 변경 이력 파일의 한 줄 형식(쓰기와 읽기) |
| `src/tidelake_loadgen/enrich/expect.py`, `parse.py` | 이벤트와 이력에서 `gold.category_activity_1m` 기대 행 계산(입출력 없음) |
| `src/tidelake_loadgen/enrich/__main__.py` | 기대 행 계산 명령의 진입점 |
| `contracts.lock` | 맞추는 [contracts](https://github.com/tidelake-data/contracts)의 버전과 커밋 |

## 개발

```bash
uv run pytest                                          # 테스트와 커버리지 하한(90%, 분기 포함)
uv run mypy && ruff check . && ruff format --check .
uv run lint-imports                                    # 의존 방향 검사
uv run python tools/generate_types.py                  # 계약에서 타입 다시 만들기
```

요구사항과 현재 동작은 메인 레포의 [`docs/capabilities/INGEST.md`](https://github.com/tidelake-data/platform/blob/main/docs/capabilities/INGEST.md)에, 작업 규칙은 이 레포의 `CLAUDE.md`에 있다.
