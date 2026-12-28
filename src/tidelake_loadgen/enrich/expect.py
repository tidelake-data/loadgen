"""silver에 있어야 할 이벤트와 원천 변경 이력에서 gold.category_activity_1m의 기대 행을 계산한다.

입출력, 시계, 난수가 없다(ENRICHOPS-R7). 파이프라인의 결합과 따로 구현해 둘을 맞대어 보려는 것이다.
규칙은 메인 레포 spec 014의 ENRICH-R2~R5와 같다.

- 상품 판: 상품 이력의 삽입·수정 줄 하나. 시작은 DB가 정한 updated_at(마이크로초)이다.
- 시각 T의 판: 시작이 T 이하인 판 가운데 나중에 적용된 것(R2). 이력 파일의 줄 순서가 적용(커밋)
  순서이므로 source_lsn 대신 줄 번호로 정한다. 없으면 category는 UNKNOWN, 가격은 0이다.
- 삭제 줄은 판을 만들지도 지우지도 않는다(R3).
- 이벤트는 product_id가 있는 것만 occurred_at의 판과 1분 구간으로 묶는다(R4). 판을 고를 때는
  occurred_at(밀리초)에 1000을 곱해 마이크로초로 비교한다.
- 주문은 마지막 상태가 삭제나 CANCELLED가 아닌 것만 ordered_at의 판과 1분 구간으로 묶는다(R5).
"""

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, fields

from tidelake_loadgen.behavior import (
    TABLE_VERSIONS,
    CategoryActivity1m,
    UserBehaviorEvent,
)
from tidelake_loadgen.history import HistoryEntry

TABLE = "gold.category_activity_1m"
UNKNOWN = "UNKNOWN"
CANCELLED = "CANCELLED"
# 구간의 길이. 잡의 기본 설정(1분)과 같아야 한다(GOLD와 같다).
WINDOW_MS = 60_000
MICROS_PER_MS = 1_000


@dataclass(frozen=True, slots=True)
class Version:
    """상품 판 하나. order는 이력에서의 적용 순서다(source_lsn의 순서와 같다)."""

    order: int
    starts_at: int
    category: str
    price: int


NO_VERSION = Version(order=-1, starts_at=0, category=UNKNOWN, price=0)


@dataclass(frozen=True, slots=True)
class Totals:
    """한 키(구간, category)에 모인 값. 필드 이름은 계약의 컬럼 이름과 같다."""

    view_count: int = 0
    click_count: int = 0
    add_to_cart_count: int = 0
    add_amount: int = 0
    event_count: int = 0
    order_count: int = 0
    order_amount: int = 0

    def plus(self, other: "Totals") -> "Totals":
        return Totals(
            *(getattr(self, field.name) + getattr(other, field.name) for field in fields(Totals))
        )

    @property
    def is_zero(self) -> bool:
        return all(getattr(self, field.name) == 0 for field in fields(Totals))


@dataclass(frozen=True, slots=True)
class ExpectedRow:
    window_start: int
    category: str
    totals: Totals


def _window(at_ms: int) -> int:
    return at_ms - at_ms % WINDOW_MS


def _versions(history: Sequence[HistoryEntry]) -> Mapping[str, tuple[Version, ...]]:
    """상품마다 판의 목록(R2, R3). 삭제 줄은 건너뛴다."""
    found: dict[str, list[Version]] = {}
    for order, item in enumerate(history):
        if item.table != "products" or item.kind == "delete":
            continue
        if item.updated_at is None:
            raise ValueError(f"상품 {item.key}의 {item.kind} 줄에 updated_at이 없다")
        version = Version(order, item.updated_at, str(item.get("category")), _int(item, "price"))
        found.setdefault(item.key, []).append(version)
    return {key: tuple(versions) for key, versions in found.items()}


def _int(item: HistoryEntry, column: str) -> int:
    value = item.get(column)
    if not isinstance(value, int):
        raise ValueError(f"{item.table} {item.key}의 {column}이 정수가 아니다: {value!r}")
    return value


def version_at(versions: Iterable[Version], at_us: int) -> Version:
    """시각 at_us의 판. 시작이 그 시각 이하인 판 가운데 나중에 적용된 것이다(R2)."""
    started = [version for version in versions if version.starts_at <= at_us]
    return max(started, key=lambda version: version.order, default=NO_VERSION)


def _event_totals(event: UserBehaviorEvent, price: int) -> Totals:
    kind = event["event_type"]
    adding = kind == "ADD_TO_CART"
    return Totals(
        view_count=int(kind == "VIEW"),
        click_count=int(kind == "CLICK"),
        add_to_cart_count=int(adding),
        add_amount=(event["quantity"] or 0) * price if adding else 0,
        event_count=1,
    )


def _unique(events: Iterable[UserBehaviorEvent]) -> list[UserBehaviorEvent]:
    """같은 event_id는 하나만 남긴다(silver가 중복을 없앤다)."""
    seen: dict[str, UserBehaviorEvent] = {}
    for event in events:
        seen.setdefault(event["event_id"], event)
    return list(seen.values())


def _event_shares(
    events: Iterable[UserBehaviorEvent], versions: Mapping[str, tuple[Version, ...]]
) -> list[tuple[int, str, Totals]]:
    shares: list[tuple[int, str, Totals]] = []
    for event in _unique(events):
        product = event["product_id"]
        if product is None:
            continue
        at_ms = event["occurred_at"]
        version = version_at(versions.get(product, ()), at_ms * MICROS_PER_MS)
        shares.append((_window(at_ms), version.category, _event_totals(event, version.price)))
    return shares


def _live_orders(history: Iterable[HistoryEntry]) -> list[HistoryEntry]:
    """주문마다 마지막 줄 가운데 삭제도 취소도 아닌 것(R5)."""
    last: dict[str, HistoryEntry] = {}
    for item in history:
        if item.table == "orders":
            last[item.key] = item
    return [
        item for item in last.values() if item.kind != "delete" and item.get("status") != CANCELLED
    ]


def _order_shares(
    history: Sequence[HistoryEntry], versions: Mapping[str, tuple[Version, ...]]
) -> list[tuple[int, str, Totals]]:
    shares: list[tuple[int, str, Totals]] = []
    for item in _live_orders(history):
        if item.ordered_at is None:
            raise ValueError(f"주문 {item.key}의 {item.kind} 줄에 ordered_at이 없다")
        version = version_at(versions.get(str(item.get("product_id")), ()), item.ordered_at)
        totals = Totals(order_count=1, order_amount=_int(item, "amount"))
        shares.append((_window(item.ordered_at // MICROS_PER_MS), version.category, totals))
    return shares


def expected_rows(
    events: Iterable[UserBehaviorEvent], history: Iterable[HistoryEntry]
) -> tuple[ExpectedRow, ...]:
    """(구간, category)마다의 기대 값을 키 순서로 돌려준다. 모든 값이 0인 행은 뺀다(ENRICHOPS-R7,
    R8).
    """
    applied = tuple(history)
    versions = _versions(applied)
    sums: dict[tuple[int, str], Totals] = {}
    for window, category, totals in [
        *_event_shares(events, versions),
        *_order_shares(applied, versions),
    ]:
        sums[(window, category)] = sums.get((window, category), Totals()).plus(totals)
    return tuple(
        ExpectedRow(window, category, totals)
        for (window, category), totals in sorted(sums.items())
        if not totals.is_zero
    )


def _file_row(row: ExpectedRow) -> dict[str, int | str]:
    """계약의 필드 순서를 따르고 버전 컬럼은 뺀다. 버전(emitted_at)은 잡이 내보낸 처리 시각이다."""
    values: dict[str, int | str] = {
        "window_start": row.window_start,
        "category": row.category,
        **asdict(row.totals),
    }
    version = TABLE_VERSIONS[TABLE]
    return {name: values[name] for name in CategoryActivity1m.__annotations__ if name != version}


def to_json(rows: Iterable[ExpectedRow]) -> str:
    """파일로 남길 형식. `{"gold.category_activity_1m": [행, ...]}`이고 행은 키 순서다."""
    return json.dumps({TABLE: [_file_row(row) for row in rows]}, ensure_ascii=False, indent=1)
