"""이벤트를 전송기로 보내는 흐름. 어디로 어떻게 보내는지는 전송기가 안다."""

from collections.abc import Iterable
from typing import Protocol

from tidelake_loadgen.behavior.contract import UserBehaviorEvent
from tidelake_loadgen.behavior.model import Message, SendReport
from tidelake_loadgen.pacing import Timing, paced

# 속도 제한(INGEST-R20)은 원천 테이블 변경도 쓰므로 공용 모듈로 옮겼다. 기존 이름은 그대로 내보낸다.
__all__ = ["Sender", "Timing", "paced", "send_all"]


class Sender(Protocol):
    def prepare(self) -> None:
        """보낼 준비가 됐는지 확인한다. 등록된 스키마가 없으면 SchemaNotRegisteredError."""

    def send(self, key: str, event: UserBehaviorEvent) -> None: ...

    def send_raw(self, key: str, value: bytes) -> None:
        """값을 직렬화하지 않고 그대로 보낸다(해독할 수 없는 메시지, INGEST-R15)."""

    def finish(self) -> SendReport:
        """남은 전송을 끝내고 결과를 돌려준다."""


def send_all(messages: Iterable[Message], sender: Sender) -> SendReport:
    """준비를 확인한 뒤 모두 보낸다. 준비가 안 됐으면 하나도 보내지 않는다(INGEST-R8)."""
    sender.prepare()
    for message in messages:
        # 키는 user_id다. 같은 사용자의 이벤트가 한 파티션에 순서대로 들어간다(INGEST-R3).
        if message.event is not None:
            sender.send(message.key, message.event)
        elif message.raw is not None:
            sender.send_raw(message.key, message.raw)
    return sender.finish()
