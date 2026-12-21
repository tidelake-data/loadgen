"""이벤트 생성의 검증(INGEST-R9, R11). 입출력 없이 돈다."""

import json
import os
import subprocess
import tomllib
import uuid
from pathlib import Path
from typing import Any

import fastavro
import pytest

from tidelake_loadgen.behavior import Plan, generate

ROOT = Path(__file__).resolve().parents[2]
BASE = 1_797_292_800_000


@pytest.fixture(scope="module")
def contract_schema() -> Any:
    """고정한 contracts 커밋의 스키마. 만든 이벤트를 이것으로 검증한다."""
    commit = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))["commit"]
    contracts = os.environ.get("CONTRACTS_DIR", str(ROOT.parent / "contracts"))
    path = "schemas/avro/commerce/behavior/UserBehaviorEvent.avsc"
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", contracts, "show", f"{commit}:{path}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return fastavro.parse_schema(json.loads(shown.stdout))


def plan(seed: int = 7, count: int = 200, base: int = BASE) -> Plan:
    return Plan(seed=seed, count=count, base_time_ms=base)


def test_ingest_r11_same_plan_gives_the_same_events() -> None:
    """[INGEST-R11] 시드, 건수, 기준 시각이 같으면 event_id와 occurred_at까지 같다."""
    assert list(generate(plan())) == list(generate(plan()))


def test_ingest_r11_different_seed_gives_different_events() -> None:
    """[INGEST-R11] 시드가 다르면 이벤트 열이 다르다."""
    first = [event["event_id"] for event in generate(plan(seed=1))]
    second = [event["event_id"] for event in generate(plan(seed=2))]

    assert set(first).isdisjoint(second)


def test_ingest_r11_base_time_shifts_only_the_timestamps() -> None:
    """[INGEST-R11] 기준 시각만 바꾸면 시각만 그만큼 밀리고 나머지는 같다."""
    early = list(generate(plan(base=BASE)))
    late = list(generate(plan(base=BASE + 60_000)))

    assert [e["occurred_at"] + 60_000 for e in early] == [e["occurred_at"] for e in late]
    assert [e["event_id"] for e in early] == [e["event_id"] for e in late]


@pytest.mark.parametrize("count", [0, 1, 1000])
def test_ingest_r9_generates_exactly_the_requested_count(count: int) -> None:
    """[INGEST-R9] 지정한 건수만큼 만든다. 0건이면 아무것도 만들지 않는다."""
    events = list(generate(plan(count=count)))

    assert len(events) == count
    assert len({event["event_id"] for event in events}) == count


def test_ingest_r9_every_event_is_valid_against_the_contract(contract_schema: Any) -> None:
    """[INGEST-R9] 만든 이벤트는 모두 계약의 스키마로 읽을 수 있는 값이다."""
    events = list(generate(plan(count=2000)))

    for event in events:
        fastavro.validate(event, contract_schema)
        assert uuid.UUID(event["event_id"]).version == 4
    assert {event["event_type"] for event in events} >= {"VIEW", "CLICK", "ADD_TO_CART"}
    assert "UNKNOWN" not in {event["event_type"] for event in events}


def test_ingest_r9_cart_events_carry_product_and_quantity() -> None:
    """[INGEST-R9] 장바구니 이벤트에는 상품과 양수의 수량이 있고, 그 밖에는 수량이 없다."""
    for event in generate(plan(count=2000)):
        if event["event_type"] in ("ADD_TO_CART", "REMOVE_FROM_CART"):
            assert event["product_id"] is not None
            assert event["quantity"] is not None
            assert event["quantity"] >= 1
        else:
            assert event["quantity"] is None


def test_ingest_r9_timestamps_start_at_base_and_never_go_back() -> None:
    """[INGEST-R9] 발생 시각은 기준 시각에서 시작해 뒤로 가지 않는다(정상 경로)."""
    stamps = [event["occurred_at"] for event in generate(plan(count=500))]

    assert stamps[0] >= BASE
    assert stamps == sorted(stamps)


def test_ingest_r11_different_seeds_never_share_a_session_id() -> None:
    """[INGEST-R11] 시드가 다른 실행은 세션 번호가 겹치지 않는다(실행마다 새 방문이다)."""
    first = {event["session_id"] for event in generate(plan(seed=1, count=2_000))}
    second = {event["session_id"] for event in generate(plan(seed=2, count=2_000))}

    assert first.isdisjoint(second)


def test_ingest_r11_session_id_carries_the_seed_and_the_user() -> None:
    """[INGEST-R11] 세션 번호는 시드와 사용자를 담고, 한 사용자의 세션은 셋 이하다."""
    events = list(generate(plan(seed=7, count=2_000)))

    by_user: dict[str, set[str]] = {}
    for event in events:
        by_user.setdefault(event["user_id"], set()).add(event["session_id"])
    for user, sessions in by_user.items():
        number = user.removeprefix("user-")
        assert all(session.startswith(f"session-7-{number}-") for session in sessions)
        assert len(sessions) <= 3
