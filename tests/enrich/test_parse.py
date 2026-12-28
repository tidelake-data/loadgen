"""이벤트 파일 한 줄 읽기(ENRICHOPS-R7의 입력)의 검증. 입출력 없이 돈다."""

import json

import pytest

from tidelake_loadgen.enrich.parse import EventFormatError, parse_event

GOOD = {
    "event_id": "e-1",
    "event_type": "ADD_TO_CART",
    "occurred_at": 1_797_328_800_000,
    "user_id": "user-000001",
    "session_id": "session-1-000001-0",
    "product_id": "p-1",
    "quantity": 2,
    "platform": "IOS",
}


def test_enrichops_r7_a_written_event_line_reads_back_as_the_same_event() -> None:
    """[ENRICHOPS-R7] 행동 이벤트 명령이 쓴 줄은 같은 이벤트로 읽힌다.

    상품과 수량은 null일 수 있다.
    """
    bare = {**GOOD, "event_type": "VIEW", "product_id": None, "quantity": None}

    assert parse_event(json.dumps(GOOD)) == GOOD
    assert parse_event(json.dumps(bare)) == bare


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"user_id": 7}, "user_id"),
        ({"platform": "TV"}, "platform"),
        ({"occurred_at": "10:00"}, "occurred_at"),
        ({"occurred_at": True}, "occurred_at"),
        ({"product_id": 3}, "product_id"),
        ({"quantity": 1.5}, "quantity"),
    ],
)
def test_enrichops_r7_an_event_with_a_wrong_type_is_refused(
    change: dict[str, object], reason: str
) -> None:
    """[ENRICHOPS-R7] 필드의 타입이나 값이 계약과 다르면 읽지 않고 어느 필드인지 알린다."""
    with pytest.raises(EventFormatError, match=reason):
        parse_event(json.dumps({**GOOD, **change}))


def test_enrichops_r7_a_line_that_is_not_an_object_is_refused() -> None:
    """[ENRICHOPS-R7] JSON 객체가 아닌 줄은 읽지 않는다."""
    with pytest.raises(EventFormatError, match="객체"):
        parse_event("[1, 2]")
