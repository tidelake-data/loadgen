"""이벤트 파일의 한 줄을 읽는다(ENRICHOPS-R6가 쓰는 형식). 입출력 없음.

파일은 loadgen이 쓴 것이지만 사람이 고치거나 잘린 파일을 받을 수 있어 필드와 타입을 확인한다.
"""

import json
from typing import Final, get_args

from tidelake_loadgen.behavior import BehaviorEventType, Platform, UserBehaviorEvent

TEXT_FIELDS: Final = ("event_id", "user_id", "session_id")
FIELDS: Final = tuple(UserBehaviorEvent.__annotations__)


class EventFormatError(ValueError):
    """이벤트 줄의 형식이 틀렸다."""


def _is_int(value: object) -> bool:
    # bool은 int의 하위 타입이라 따로 막는다.
    return isinstance(value, int) and not isinstance(value, bool)


def _problem(found: dict[str, object]) -> str | None:
    """틀린 점 하나를 말한다. 없으면 None이다."""
    missing = [field for field in FIELDS if field not in found]
    if missing:
        return f"필드가 없다: {missing}"
    for field in TEXT_FIELDS:
        if not isinstance(found[field], str):
            return f"{field}는 문자열이어야 한다"
    if found["event_type"] not in get_args(BehaviorEventType):
        return f"모르는 event_type이다: {found['event_type']!r}"
    if found["platform"] not in get_args(Platform):
        return f"모르는 platform이다: {found['platform']!r}"
    if not _is_int(found["occurred_at"]):
        return "occurred_at은 정수여야 한다"
    if not (found["product_id"] is None or isinstance(found["product_id"], str)):
        return "product_id는 문자열이나 null이어야 한다"
    if not (found["quantity"] is None or _is_int(found["quantity"])):
        return "quantity는 정수나 null이어야 한다"
    return None


def parse_event(line: str) -> UserBehaviorEvent:
    """이벤트 줄 하나. 형식이 틀리면 EventFormatError다."""
    try:
        found = json.loads(line)
    except json.JSONDecodeError as error:
        raise EventFormatError(f"JSON이 아니다: {line[:80]!r}") from error
    if not isinstance(found, dict):
        raise EventFormatError(f"객체가 아니다: {line[:80]!r}")
    problem = _problem(found)
    if problem is not None:
        raise EventFormatError(problem)
    return UserBehaviorEvent(
        event_id=found["event_id"],
        event_type=found["event_type"],
        occurred_at=found["occurred_at"],
        user_id=found["user_id"],
        session_id=found["session_id"],
        product_id=found["product_id"],
        quantity=found["quantity"],
        platform=found["platform"],
    )
