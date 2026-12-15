"""이벤트를 전송기로 보내는 흐름. 어디로 어떻게 보내는지는 전송기가 안다."""

from collections.abc import Iterable
from typing import Protocol

from tidelake_loadgen.behavior.contract import KEY_FIELD, UserBehaviorEvent
from tidelake_loadgen.behavior.model import SendReport


class Sender(Protocol):
    def prepare(self) -> None:
        """보낼 준비가 됐는지 확인한다. 등록된 스키마가 없으면 SchemaNotRegisteredError."""

    def send(self, key: str, event: UserBehaviorEvent) -> None: ...

    def finish(self) -> SendReport:
        """남은 전송을 끝내고 결과를 돌려준다."""


def send_all(events: Iterable[UserBehaviorEvent], sender: Sender) -> SendReport:
    """준비를 확인한 뒤 모두 보낸다. 준비가 안 됐으면 하나도 보내지 않는다(INGEST-R8)."""
    sender.prepare()
    for event in events:
        # 같은 사용자의 이벤트가 한 파티션에 순서대로 들어가게 user_id를 키로 쓴다(INGEST-R3).
        sender.send(event[KEY_FIELD], event)
    return sender.finish()
