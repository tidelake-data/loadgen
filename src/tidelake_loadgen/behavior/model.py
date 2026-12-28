"""행동 이벤트 생성과 전송에 쓰는 값."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from tidelake_loadgen.behavior.contract import (
    BehaviorCount1m,
    ProductActivity1m,
    SessionFunnel,
    UserBehaviorEvent,
)

# 파이프라인이 메시지에 내려야 할 판정. 사유 코드는 메인 레포 spec 004의 표와 같다.
VALID: Final = "VALID"
DUPLICATE: Final = "DUPLICATE"
UNDECODABLE: Final = "UNDECODABLE"
MISSING_PRODUCT: Final = "MISSING_PRODUCT"
INVALID_QUANTITY: Final = "INVALID_QUANTITY"
FUTURE_TIMESTAMP: Final = "FUTURE_TIMESTAMP"
LATE: Final = "LATE"

# 쏠림을 만들 때 이벤트를 몰아 주는 상품(INGEST-R17).
# 평소 상품 번호와 겹치지 않아 몰린 건수를 정확히 셀 수 있다.
HOT_PRODUCT: Final = "product-hot"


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
    # 상품을 고를 목록. 비어 있으면 `product-0000`부터 products개의 번호에서 고른다.
    # 원천 DB에 실제로 있는 상품을 주면 이벤트에 그 시점의 상품 정보를 붙일 수 있다(ENRICHOPS-R6).
    product_ids: tuple[str, ...] = ()

    @property
    def max_span_ms(self) -> int:
        """첫 이벤트와 마지막 이벤트의 발생 시각이 벌어질 수 있는 최대 폭."""
        return self.count * 2 * self.mean_interval_ms


@dataclass(frozen=True, slots=True)
class FaultRates:
    """일부러 섞을 결함의 비율(0 이상 1 미만). 건수는 계획의 건수에 곱해 반올림한다.

    skew와 late는 격리되는 결함이 아니다. 유효한 이벤트의 상품과 발생 시각을 바꿔
    집계가 쏠림과 늦은 이벤트를 견디는지 본다(INGEST-R17, R18).
    """

    duplicate: float = 0.0
    out_of_order: float = 0.0
    violation: float = 0.0
    undecodable: float = 0.0
    skew: float = 0.0
    late: float = 0.0

    @property
    def each(self) -> tuple[float, ...]:
        return (
            self.duplicate,
            self.out_of_order,
            self.violation,
            self.undecodable,
            self.skew,
            self.late,
        )

    @property
    def any(self) -> bool:
        return any(self.each)


@dataclass(frozen=True, slots=True)
class Message:
    """Kafka로 나가는 메시지 하나와 파이프라인이 내려야 할 판정.

    event가 없으면 raw를 값으로 그대로 보낸다(해독할 수 없는 메시지, INGEST-R15).
    """

    key: str
    verdict: str
    event: UserBehaviorEvent | None = None
    raw: bytes | None = None


@dataclass(frozen=True, slots=True)
class Gold:
    """gold 세 테이블에 있어야 할 행(INGEST-R19). 행은 계약의 타입이고 키 순서로 놓인다."""

    behavior_counts_1m: tuple[BehaviorCount1m, ...]
    product_activity_1m: tuple[ProductActivity1m, ...]
    session_funnel: tuple[SessionFunnel, ...]


@dataclass(frozen=True, slots=True)
class Expected:
    """보낸 메시지에 대해 파이프라인이 만들어야 할 결과(INGEST-R16, R19)."""

    sent: int
    silver_event_ids: tuple[str, ...]
    quarantined: Mapping[str, int]
    duplicates: int
    gold: Gold


class FaultPlanError(ValueError):
    """요청한 비율의 결함을 이 계획에 넣을 수 없다."""


@dataclass(frozen=True, slots=True)
class SendReport:
    """브로커가 확인한 건수와 전달에 실패한 건수(INGEST-R9)."""

    acked: int
    failed: int


class SchemaNotRegisteredError(Exception):
    """주제에 등록된 스키마가 없다. 생산자는 등록하지 않으므로 보내지 않는다(INGEST-R8)."""
