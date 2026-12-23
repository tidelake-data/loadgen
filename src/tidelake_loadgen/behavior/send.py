"""이벤트를 전송기로 보내는 흐름. 어디로 어떻게 보내는지는 전송기가 안다."""

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Protocol

from tidelake_loadgen.behavior.contract import UserBehaviorEvent
from tidelake_loadgen.behavior.model import Message, SendReport


class Sender(Protocol):
    def prepare(self) -> None:
        """보낼 준비가 됐는지 확인한다. 등록된 스키마가 없으면 SchemaNotRegisteredError."""

    def send(self, key: str, event: UserBehaviorEvent) -> None: ...

    def send_raw(self, key: str, value: bytes) -> None:
        """값을 직렬화하지 않고 그대로 보낸다(해독할 수 없는 메시지, INGEST-R15)."""

    def finish(self) -> SendReport:
        """남은 전송을 끝내고 결과를 돌려준다."""


@dataclass(frozen=True, slots=True)
class Timing:
    """속도를 맞추는 데 쓰는 시계(초)와 기다림. 진입점이 실제 것을 넘긴다."""

    clock: Callable[[], float]
    sleep: Callable[[float], None]


def paced(messages: Iterable[Message], rate: float, timing: Timing) -> Iterator[Message]:
    """초당 `rate`건을 넘지 않게 메시지를 넘긴다(INGEST-R20).

    메시지마다 1/rate초의 자리를 주고, 자리가 끝나기 전이면 그때까지 기다린다.
    기다린 시간을 더해 가지 않고 시작 시각에서 계산하므로 오차가 쌓이지 않는다.
    """
    started = timing.clock()
    for sent, message in enumerate(messages, start=1):
        yield message
        remaining = started + sent / rate - timing.clock()
        if remaining > 0:
            timing.sleep(remaining)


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
