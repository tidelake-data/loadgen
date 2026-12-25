"""변경을 저장소에 순서대로 적용하고 테이블과 종류별로 센다. 저장소가 무엇인지는 모른다."""

from collections.abc import Iterable, Mapping
from typing import Protocol

from tidelake_loadgen.commerce.model import TABLES, Change, Counts, Table


class Store(Protocol):
    """원천 테이블에 변경 하나를 커밋한다. 변경 하나가 트랜잭션 하나다."""

    def apply(self, change: Change) -> None: ...


def apply_all(changes: Iterable[Change], store: Store) -> Mapping[Table, Counts]:
    counts = dict.fromkeys(TABLES, Counts())
    for change in changes:
        store.apply(change)
        table = change.row.table
        counts[table] = counts[table].plus(change.kind)
    return counts
