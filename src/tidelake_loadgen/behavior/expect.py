"""보낸 메시지에서 파이프라인이 만들어야 할 결과를 계산한다(INGEST-R16, R19). 입출력 없음."""

import collections
import json
from collections.abc import Iterable

from tidelake_loadgen.behavior.aggregate import aggregate
from tidelake_loadgen.behavior.contract import UserBehaviorEvent
from tidelake_loadgen.behavior.model import DUPLICATE, VALID, Expected, Message


def silver(messages: Iterable[Message]) -> list[UserBehaviorEvent]:
    """silver에 있어야 할 이벤트를 보내는 순서대로 돌려준다(유효한 메시지의 이벤트, ENRICH-R15)."""
    return [
        message.event
        for message in messages
        if message.verdict == VALID and message.event is not None
    ]


def to_lines(events: Iterable[UserBehaviorEvent]) -> str:
    """이벤트 파일의 내용. 한 줄에 이벤트 JSON 하나다(필드는 계약의 이벤트와 같다, ENRICH-R15)."""
    return "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events)


def expect(messages: Iterable[Message]) -> Expected:
    """silver의 event_id, 사유별 격리 건수, 중복 건수를 세고 gold의 기대 값을 계산한다."""
    kept: list[UserBehaviorEvent] = []
    quarantined: collections.Counter[str] = collections.Counter()
    duplicates = 0
    sent = 0
    for message in messages:
        sent += 1
        if message.verdict == DUPLICATE:
            duplicates += 1
        elif message.verdict == VALID and message.event is not None:
            kept.append(message.event)
        else:
            quarantined[message.verdict] += 1
    return Expected(
        sent=sent,
        silver_event_ids=tuple(sorted(event["event_id"] for event in kept)),
        quarantined=dict(quarantined),
        duplicates=duplicates,
        # gold는 silver를 읽어 만들므로 silver에 있어야 할 이벤트만 센다.
        gold=aggregate(kept),
    )


def to_json(expected: Expected) -> str:
    """파일로 남길 형식. 같은 기대 결과는 글자까지 같게 키를 이름 순서로 적는다.

    gold의 행만은 계약 스키마의 필드 순서를 지킨다(그 순서가 테이블의 컬럼 순서다).
    """
    return json.dumps(
        {
            "duplicates": expected.duplicates,
            "gold": {
                "behavior_counts_1m": list(expected.gold.behavior_counts_1m),
                "product_activity_1m": list(expected.gold.product_activity_1m),
                "session_funnel": list(expected.gold.session_funnel),
            },
            "quarantined": dict(sorted(expected.quarantined.items())),
            "sent": expected.sent,
            "silver_event_ids": list(expected.silver_event_ids),
        },
        indent=1,
    )
