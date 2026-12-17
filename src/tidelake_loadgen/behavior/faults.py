"""만든 이벤트 열에 결함을 섞는다. 입출력, 시계, 전역 난수를 쓰지 않는다.

파이프라인이 중복, 순서 뒤바뀜, 불량, 상품 쏠림, 늦은 이벤트를 제대로 다루는지
건수로 확인하려고 일부러 넣는다.
무엇을 넣었는지를 메시지의 판정(verdict)으로 같이 돌려준다.
"""

import random
from collections.abc import Iterable, Iterator, Sequence

from tidelake_loadgen.behavior.contract import KEY_FIELD, UserBehaviorEvent
from tidelake_loadgen.behavior.model import (
    DUPLICATE,
    FUTURE_TIMESTAMP,
    HOT_PRODUCT,
    INVALID_QUANTITY,
    LATE,
    MISSING_PRODUCT,
    UNDECODABLE,
    VALID,
    FaultPlanError,
    FaultRates,
    Message,
)

VIOLATIONS = (MISSING_PRODUCT, INVALID_QUANTITY, FUTURE_TIMESTAMP, LATE)
CART_EVENTS = frozenset({"ADD_TO_CART", "REMOVE_FROM_CART"})
# 판정의 경계(미래 5분, 지연 1시간)에서 멀리 둔다. 보내는 데 걸린 시간에 결과가 흔들리지 않는다.
FUTURE_SHIFT_MS = 24 * 3_600_000
LATE_SHIFT_MS = 2 * 3_600_000
# 늦었지만 유효한 이벤트의 발생 시각이 기준 시각보다 얼마나 과거인지(INGEST-R18).
# silver의 판정 기간(1시간)의 경계에서 멀어, 보내는 데 걸린 시간에 판정이 흔들리지 않는다.
BACKDATE_MIN_MS = 10 * 60_000
BACKDATE_MAX_MS = 30 * 60_000
# 순서를 바꿀 때 한 메시지를 최대 몇 자리 뒤로 미루는지.
MAX_SHIFT = 50
# 다시 보내는 메시지가 원본 뒤 몇 자리 안에 오는지.
MAX_RESEND_GAP = 100


def plain(events: Iterable[UserBehaviorEvent]) -> Iterator[Message]:
    """결함 없이 그대로 보낼 메시지로 감싼다."""
    for event in events:
        yield Message(key=event[KEY_FIELD], verdict=VALID, event=event)


def inject(
    events: Sequence[UserBehaviorEvent], rates: FaultRates, seed: int, base_time_ms: int
) -> list[Message]:
    """이벤트 열에 비율만큼 결함을 섞어 보낼 순서대로 돌려준다(INGEST-R13~R15, R17, R18).

    같은 이벤트 열, 비율, 시드면 결과가 같다. 건수는 이벤트 수에 비율을 곱해 반올림한다.
    """
    _check(rates)
    total = len(events)
    # 이벤트를 만든 난수와 섞이지 않게 따로 둔다. 암호용이 아니라 재현용이다.
    rng = random.Random(f"faults:{seed}")  # noqa: S311
    violations = round(total * rates.violation)
    undecodable = round(total * rates.undecodable)
    picked = rng.sample(range(total), violations + undecodable)

    messages = list(plain(events))
    for turn, index in enumerate(picked[:violations]):
        reason = VIOLATIONS[turn % len(VIOLATIONS)]
        broken = _violate(events[index], reason, turn, base_time_ms)
        messages[index] = Message(key=broken[KEY_FIELD], verdict=reason, event=broken)
    for turn, index in enumerate(picked[violations:]):
        messages[index] = Message(
            key=events[index][KEY_FIELD], verdict=UNDECODABLE, raw=_garbage(turn, index)
        )

    # 쏠림과 늦은 이벤트는 난수를 따로 쓴다. 비율이 0이면 004와 같은 열이 나오고,
    # 켜도 다른 결함이 들어가는 자리가 달라지지 않는다.
    messages = _skew(messages, round(total * rates.skew), seed)
    messages = _backdate(messages, round(total * rates.late), seed, base_time_ms)

    order = _reorder([event["occurred_at"] for event in events], rates.out_of_order, rng)
    return _resend([messages[index] for index in order], round(total * rates.duplicate), rng)


def _check(rates: FaultRates) -> None:
    if any(not 0 <= rate < 1 for rate in rates.each):
        raise FaultPlanError(f"비율은 0 이상 1 미만이어야 한다: {rates}")
    if rates.violation + rates.undecodable > 1:
        raise FaultPlanError("규칙 위반과 해독 불가 비율의 합이 1을 넘는다")


def _violate(
    event: UserBehaviorEvent, reason: str, turn: int, base_time_ms: int
) -> UserBehaviorEvent:
    """이벤트가 사유 하나의 규칙만 어기게 고친다. 나머지 필드는 그대로 둔다."""
    broken = event.copy()
    if reason == MISSING_PRODUCT:
        # 조회는 상품이 없어도 되므로 상품이 꼭 있어야 하는 종류로 바꾼다.
        if broken["event_type"] == "VIEW":
            broken["event_type"] = "CLICK"
        broken["product_id"] = None
    elif reason == INVALID_QUANTITY:
        if broken["event_type"] not in CART_EVENTS:
            broken["event_type"] = "ADD_TO_CART"
        # 수량이 없는 경우와 1보다 작은 경우를 번갈아 만든다.
        broken["quantity"] = None if (turn // len(VIOLATIONS)) % 2 else 0
    elif reason == FUTURE_TIMESTAMP:
        broken["occurred_at"] = base_time_ms + FUTURE_SHIFT_MS
    else:
        broken["occurred_at"] = base_time_ms - LATE_SHIFT_MS
    return broken


def _valid_positions(messages: Sequence[Message], count: int, what: str) -> list[int]:
    """유효한 메시지의 자리. count건을 고를 수 없으면 조용히 줄이지 않고 거부한다."""
    valid = [position for position, message in enumerate(messages) if message.verdict == VALID]
    if count > len(valid):
        raise FaultPlanError(f"{what} 유효한 이벤트가 모자란다: {count}건을 넣을 수 없다")
    return valid


def _replaced(
    messages: Sequence[Message], positions: Iterable[int], field: str, values: Iterable[object]
) -> list[Message]:
    """고른 자리의 이벤트에서 필드 하나만 바꾼 메시지 열을 돌려준다. 판정과 키는 그대로다."""
    changed = list(messages)
    for position, value in zip(positions, values, strict=False):
        message = changed[position]
        if message.event is None:  # pragma: no cover  # 유효한 메시지는 항상 이벤트를 가진다
            continue
        event = message.event.copy()
        event[field] = value  # type: ignore[literal-required]  # 필드 이름은 이 모듈의 두 호출이 정한다
        changed[position] = Message(key=message.key, verdict=message.verdict, event=event)
    return changed


def _skew(messages: Sequence[Message], count: int, seed: int) -> list[Message]:
    """유효한 메시지 중 count건의 상품을 하나로 몬다(INGEST-R17).

    격리될 메시지를 고르지 않으므로 몰린 건수가 그대로 집계의 입력이 된다.
    """
    valid = _valid_positions(messages, count, "상품을 몰아 줄")
    rng = random.Random(f"skew:{seed}")  # noqa: S311  # 재현용이다
    return _replaced(messages, rng.sample(valid, count), "product_id", [HOT_PRODUCT] * count)


def _backdate(
    messages: Sequence[Message], count: int, seed: int, base_time_ms: int
) -> list[Message]:
    """유효한 메시지 중 count건의 발생 시각을 판정 기간 안의 과거로 옮긴다(INGEST-R18).

    보내는 자리는 그대로라 도착은 제때이고 발생 시각만 이르다. 파이프라인에는 늦게 온 이벤트다.
    """
    valid = _valid_positions(messages, count, "늦게 보낼")
    rng = random.Random(f"late:{seed}")  # noqa: S311  # 재현용이다
    picked = rng.sample(valid, count)
    times = [base_time_ms - rng.randint(BACKDATE_MIN_MS, BACKDATE_MAX_MS) for _ in picked]
    return _replaced(messages, picked, "occurred_at", times)


def _garbage(turn: int, index: int) -> bytes:
    """Avro로 읽을 수 없는 값. 형식 표시조차 없는 것과, 표시는 맞지만 없는 스키마를 가리키는 것."""
    if turn % 2:
        return b"\x00\xff\xff\xff\xff" + f"broken-{index}".encode()
    return f"not-avro-{index}".encode()


def _reorder(timestamps: Sequence[int], rate: float, rng: random.Random) -> list[int]:
    """보낼 순서를 돌려준다. 비율만큼의 메시지가 제자리보다 늦게 나간다(INGEST-R14).

    구간을 나눠 구간의 첫 메시지를 끝으로 미룬다. 구간이 겹치지 않아
    앞 메시지보다 발생 시각이 이른 메시지가 정확히 고른 구간 수만큼 생긴다.
    """
    total = len(timestamps)
    order = list(range(total))
    moves = round(total * rate)
    if moves == 0:
        return order
    size = min(MAX_SHIFT + 1, total // moves)
    starts = [
        start
        for start in range(0, total - size + 1, max(size, 1))
        # 발생 시각이 같으면 미뤄도 순서가 뒤바뀐 것이 아니다.
        if size > 1 and timestamps[start] < timestamps[start + size - 1]
    ]
    if len(starts) < moves:
        raise FaultPlanError(f"순서를 뒤바꿀 자리가 모자란다: {moves}건을 넣을 수 없다")
    for start in rng.sample(starts, moves):
        order[start : start + size] = [*range(start + 1, start + size), start]
    return order


def _resend(messages: list[Message], count: int, rng: random.Random) -> list[Message]:
    """유효한 메시지 중 count건을 골라 원본 뒤에 한 번씩 더 넣는다(INGEST-R13)."""
    valid = _valid_positions(messages, count, "다시 보낼")
    last = len(messages) - 1
    copies: dict[int, list[Message]] = {}
    for position in rng.sample(valid, count):
        original = messages[position]
        after = min(position + rng.randint(1, MAX_RESEND_GAP), last)
        copies.setdefault(after, []).append(
            Message(key=original.key, verdict=DUPLICATE, event=original.event)
        )
    mixed: list[Message] = []
    for position, message in enumerate(messages):
        mixed.append(message)
        mixed.extend(copies.get(position, ()))
    return mixed
