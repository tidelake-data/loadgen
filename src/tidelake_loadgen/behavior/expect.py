"""보낸 메시지에서 파이프라인이 만들어야 할 결과를 계산한다(INGEST-R16). 입출력 없음."""

import collections
import json
from collections.abc import Iterable

from tidelake_loadgen.behavior.model import DUPLICATE, VALID, Expected, Message


def expect(messages: Iterable[Message]) -> Expected:
    """silver에 있어야 할 event_id, 사유별 격리 건수, 중복으로 빠질 건수를 센다."""
    silver: list[str] = []
    quarantined: collections.Counter[str] = collections.Counter()
    duplicates = 0
    sent = 0
    for message in messages:
        sent += 1
        if message.verdict == DUPLICATE:
            duplicates += 1
        elif message.verdict == VALID and message.event is not None:
            silver.append(message.event["event_id"])
        else:
            quarantined[message.verdict] += 1
    return Expected(
        sent=sent,
        silver_event_ids=tuple(sorted(silver)),
        quarantined=dict(quarantined),
        duplicates=duplicates,
    )


def to_json(expected: Expected) -> str:
    """파일로 남길 형식. 같은 기대 결과는 글자까지 같게 키를 정렬한다."""
    return json.dumps(
        {
            "sent": expected.sent,
            "silver_event_ids": list(expected.silver_event_ids),
            "quarantined": dict(expected.quarantined),
            "duplicates": expected.duplicates,
        },
        sort_keys=True,
        indent=1,
    )
