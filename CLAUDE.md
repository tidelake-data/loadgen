# loadgen

커머스 행동 이벤트를 만들어 Kafka로 보내는 부하 생성기다. 파이프라인의 정확성을 건수로 검증할 수 있게, 같은 입력이면 같은 이벤트를 만든다.
요구사항과 추적 색인은 메인 레포(`../../docs/capabilities/INGEST.md`, `../../docs/trace/INGEST.md`)에 있다.

## 구조

| 경로 | 내용 |
| --- | --- |
| `src/tidelake_loadgen/__main__.py` | 진입점. 인자와 설정을 읽고 조립해 실행 |
| `src/tidelake_loadgen/config.py` | 접속 설정(환경변수) |
| `src/tidelake_loadgen/behavior/generate.py` | 이벤트 생성. 입출력, 시계, 전역 난수 없음 |
| `src/tidelake_loadgen/behavior/faults.py` | 결함 주입(중복, 순서 뒤바뀜, 규칙 위반, 해독 불가)과 상품 쏠림, 늦은 이벤트. 입출력, 시계, 전역 난수 없음 |
| `src/tidelake_loadgen/behavior/aggregate.py` | silver에 있어야 할 이벤트에서 gold 세 테이블의 기대 값 계산 |
| `src/tidelake_loadgen/behavior/expect.py` | 보낸 메시지에서 기대 결과(silver의 `event_id`, 사유별 격리 건수, gold의 키별 값) 계산 |
| `src/tidelake_loadgen/behavior/send.py` | 전송 흐름과 전송기 인터페이스 |
| `src/tidelake_loadgen/behavior/io.py` | Kafka와 스키마 레지스트리 어댑터 |
| `src/tidelake_loadgen/behavior/contract.py` | 계약에서 생성한 타입(이벤트와 gold 테이블의 행). 직접 고치지 않는다 |
| `src/tidelake_loadgen/commerce/__main__.py` | 원천 DB 테이블 셋(`products`, `customers`, `orders`) 변경 명령의 진입점. 결과는 테이블마다 `<테이블> inserted=N updated=N deleted=N` 한 줄 |
| `src/tidelake_loadgen/commerce/model.py` | 테이블, 행, 변경, 변경 비율, 건수 값 객체 |
| `src/tidelake_loadgen/commerce/generate.py` | 변경 생성(상품→회원→주문 순, 주문은 살아 있는 회원·상품만 가리킨다). 입출력, 시계, 전역 난수 없음 |
| `src/tidelake_loadgen/commerce/apply.py` | 변경 적용 흐름과 저장소 인터페이스 |
| `src/tidelake_loadgen/commerce/io.py` | PostgreSQL 어댑터(`psycopg.sql`로 문장 생성, 변경 적용과 컬럼 추가·삭제). 커버리지에서 뺐다 |
| `src/tidelake_loadgen/commerce/faults.py` | CDC 토픽 셋의 결함 레코드 생성과 기대 파일, 명령 진입점(`run`만 `faults_io`를 싣는다). 생성은 입출력, 시계, 전역 난수 없음 |
| `src/tidelake_loadgen/commerce/faults_io.py` | 결함 레코드의 Kafka와 스키마 레지스트리 어댑터(`cdc-fault` 계정). 커버리지에서 뺐다 |
| `src/tidelake_loadgen/commerce/schema.py` | 원천 테이블의 계약 밖 컬럼 추가·삭제 명령(`migrator` 계정). 계약의 컬럼은 거부한다 |
| `src/tidelake_loadgen/commerce/contract.py` | 계약에서 생성한 변경 레코드 타입, 테이블별 토픽과 컬럼(`sources.toml`). 직접 고치지 않는다 |
| `src/tidelake_loadgen/history.py`, `enrich/` | 원천 변경 이력의 줄 형식(`commerce`가 쓰고 `enrich`가 읽는다)과 `gold.category_activity_1m` 기대 행 계산(ENRICHOPS-R5~R7). `enrich/expect.py`는 입출력 없음 |
| `src/tidelake_loadgen/pacing.py` | 초당 건수 상한(`--rate`). 행동 이벤트와 원천 테이블 변경이 함께 쓴다 |
| `contracts.lock` | 맞추는 `contracts`의 버전과 커밋 |
| `tools/generate_types.py` | 고정한 커밋의 스키마에서 타입을 생성 |

## 명령

```bash
uv run python -m tidelake_loadgen --count 1000 --seed 1   # 접속 정보는 환경변수(.env.example)
uv run python -m tidelake_loadgen --count 10000 --duplicate-rate 0.05 --out-of-order-rate 0.1 \
  --violation-rate 0.02 --undecodable-rate 0.001 --skew-rate 0.5 --late-rate 0.05 \
  --expect-file expected.json                             # 결함, 상품 쏠림, 늦은 이벤트를 섞고 기대 결과를 남긴다
uv run python -m tidelake_loadgen --count 30000 --rate 250  # 초당 250건을 넘지 않게 보낸다(보내는 도중의 장애 검증용)
uv run python -m tidelake_loadgen.commerce --count 10000 --id-prefix run-1 --rate 100 --history-file h.jsonl  # 초당 100건 이하, 이력을 남긴다
uv run python -m tidelake_loadgen.commerce.faults --count 20 --seed 7 --expect-file f.json  # CDC 토픽에 결함 레코드
uv run python -m tidelake_loadgen.commerce.schema add --table products --column note   # 계약 밖 컬럼(drop으로 지운다)
uv run pytest                                              # 테스트와 커버리지 하한(90%, 분기 포함)
uv run mypy && ruff check . && ruff format --check .
uv run lint-imports                                        # 의존 방향 검사
uv run python tools/generate_types.py                      # 계약에서 타입 다시 만들기
python3 .claude/harness/check.py                           # 하네스 배포 파일이 고쳐지지 않았는지
```

작업을 끝내기 전에 모두 돌리고 결과를 그대로 보고한다.

## 이 레포의 규칙

공통 작업 규칙은 메인 레포 `CLAUDE.md`에, 구조와 테스트는 `.claude/rules/`에 있다. 여기에는 자주 틀리는 것만 적는다.

- **스키마를 등록하지 않는다.** 주제에 등록된 최신 스키마로만 직렬화하고, 없으면 보내지 않고 실패한다. 자동 등록을 켜지 않는다.
- **생성은 재현할 수 있어야 한다.** 시드, 건수, 기준 시각이 같으면 `event_id`와 `occurred_at`까지 같다. `generate.py`에서 현재 시각이나 전역 난수를 쓰지 않는다.
- **이벤트 형식을 손으로 정의하지 않는다.** `contract.py`는 생성물이다. 계약이 바뀌면 `contracts.lock`을 올리고 다시 생성한다. 테스트가 생성물이 최신인지 본다.
- **세션 번호에는 시드가 들어간다.** `session-<시드>-<사용자>-<번호>`다. 시드가 다른 실행은 번호가 겹치지 않는다. gold 잡은 끝난 세션의 번호로 온 이벤트를 집계에 넣지 않으므로(메인 레포 GOLD-R4), 같은 스택에 같은 시드로 다시 보내지 않는다.
- **결함도 재현할 수 있어야 한다.** 시드와 비율이 같으면 섞인 결과와 기대 결과의 silver·격리 부분이 같다. gold의 값은 구간의 시각을 가지므로 기준 시각까지 같아야 같다. 비율을 맞출 수 없으면 조용히 줄이지 않고 실패한다.
- **쏠림과 늦은 이벤트는 유효한 이벤트만 바꾼다.** 난수를 따로 써서 다른 결함이 들어가는 자리를 바꾸지 않는다. gold 기대 값의 규칙(`aggregate.py`)은 메인 레포 spec의 GOLD-R2~R4와 같아야 한다.
- **발생 시각은 지금부터 앞으로 늘어난다.** 폭이 4분을 넘는 계획은 보내지 않는다(파이프라인이 5분 넘게 미래인 이벤트를 격리한다). 건수가 크면 `--mean-interval-ms`를 줄인다.
- **메시지 키는 `user_id`다.** 같은 사용자의 이벤트가 한 파티션에 순서대로 들어간다.
- **CDC 결함 레코드의 키는 `fault-<시드>-<번호>`다.** CDC 토픽은 압축 토픽이라 키 없는 메시지를 브로커가 거부한다. 규칙 위반 레코드는 레지스트리의 최신 스키마 번호로 쓰고 등록하지 않는다.
- **결과 출력은 한 줄이다.** `acked=<건수> failed=<건수>`. 메인 레포의 e2e가 이 줄을 읽는다. 형식을 바꾸면 e2e도 함께 고친다.
- **이력 파일의 줄 순서가 적용 순서이고 시각은 DB가 `RETURNING`으로 정한 값(UTC 마이크로초)이다.** 기대 행(`enrich`)은 줄 번호를 `source_lsn` 대신 쓰므로 여러 프로세스가 한 파일에 쓰지 않는다. 행동 이벤트의 `--products-file`·`--events-file`과 `python -m tidelake_loadgen.enrich`의 사용법은 README에 있다.
- `io.py`는 커버리지에서 뺐다. 실제 클러스터에서 메인 레포의 e2e가 검증한다. 판정 로직을 여기에 넣지 않는다.
- 접속 정보를 코드나 파일에 적지 않는다. `.env` 계열 파일은 읽지 않는다.
- `.harness.lock`에 적힌 파일(`.claude/`, `CONSTRAINTS.md`, `ruff.toml`, CI 워크플로, `lefthook.yml`)은 메인 레포에서 배포된 것이다. 여기서 고치지 않는다.
