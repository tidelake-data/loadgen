"""보내거나 적용하는 속도를 초당 건수 상한에 맞춘다. 행동 이벤트와 원천 테이블 변경이 함께 쓴다."""

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Timing:
    """속도를 맞추는 데 쓰는 시계(초)와 기다림. 진입점이 실제 것을 넘긴다."""

    clock: Callable[[], float]
    sleep: Callable[[float], None]


def paced[Item](items: Iterable[Item], rate: float, timing: Timing) -> Iterator[Item]:
    """초당 `rate`건을 넘지 않게 넘긴다(INGEST-R20, CDCOPS-R10, R11).

    한 건마다 1/rate초의 자리를 주고, 자리가 끝나기 전이면 그때까지 기다린다.
    기다린 시간을 더해 가지 않고 시작 시각에서 계산하므로 오차가 쌓이지 않는다.
    """
    started = timing.clock()
    for done, item in enumerate(items, start=1):
        yield item
        remaining = started + done / rate - timing.clock()
        if remaining > 0:
            timing.sleep(remaining)
