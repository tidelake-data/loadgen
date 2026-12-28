"""변경을 저장소에 순서대로 적용하고 테이블과 종류별로 센다. 저장소가 무엇인지는 모른다."""

from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Protocol

from tidelake_loadgen.commerce.model import TABLES, Change, Counts, Stamp, Table
from tidelake_loadgen.history import HistoryEntry


class Store(Protocol):
    """원천 테이블에 변경 하나를 커밋한다. 변경 하나가 트랜잭션 하나다."""

    def apply(self, change: Change) -> Stamp: ...


EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)


def micros(at: datetime) -> int:
    """UTC 기준 마이크로초 정수. 시간대 없는 시각은 기준을 알 수 없어 받지 않는다."""
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError(f"시간대 없는 시각은 받지 않는다: {at.isoformat()}")
    return (at - EPOCH) // MICROSECOND


def stamp(columns: Sequence[str], values: Sequence[datetime]) -> Stamp:
    """`RETURNING`이 돌려준 시각 컬럼(이름, 값)을 시각 묶음으로 바꾼다(ENRICHOPS-R5)."""
    found = {name: micros(value) for name, value in zip(columns, values, strict=True)}
    return Stamp(updated_at=found.get("updated_at"), ordered_at=found.get("ordered_at"))


def entry(change: Change, at: Stamp) -> HistoryEntry:
    """적용한 변경 하나의 이력. 시각은 저장소가 돌려준 값을 그대로 쓴다."""
    return HistoryEntry(
        table=change.row.table,
        kind=change.kind,
        key=change.row.key,
        values=change.row.values,
        updated_at=at.updated_at,
        ordered_at=at.ordered_at,
    )


def apply_all(
    changes: Iterable[Change],
    store: Store,
    record: Callable[[HistoryEntry], None] | None = None,
) -> Mapping[Table, Counts]:
    """변경을 순서대로 적용하고, record가 있으면 적용한 변경마다 이력을 바로 넘긴다."""
    counts = dict.fromkeys(TABLES, Counts())
    for change in changes:
        at = store.apply(change)
        if record is not None:
            record(entry(change, at))
        table = change.row.table
        counts[table] = counts[table].plus(change.kind)
    return counts
