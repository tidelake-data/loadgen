"""행동 이벤트 생성과 전송에 쓰는 값."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Plan:
    """무엇을 만들지. 같은 계획은 같은 이벤트 열을 만든다(INGEST-R11)."""

    seed: int
    count: int
    base_time_ms: int
    users: int = 1000
    products: int = 500
    # 이벤트 사이의 평균 간격. 발생 시각은 기준 시각에서 이 간격으로 늘어난다.
    mean_interval_ms: int = 10


@dataclass(frozen=True, slots=True)
class SendReport:
    """브로커가 확인한 건수와 전달에 실패한 건수(INGEST-R9)."""

    acked: int
    failed: int


class SchemaNotRegisteredError(Exception):
    """주제에 등록된 스키마가 없다. 생산자는 등록하지 않으므로 보내지 않는다(INGEST-R8)."""
