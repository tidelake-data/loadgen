"""변경을 저장소에 순서대로 적용하고 종류별로 센다. 저장소가 무엇인지는 모른다."""

from collections.abc import Iterable
from typing import Protocol

from tidelake_loadgen.products.model import Change, Counts


class Store(Protocol):
    """원천 테이블에 변경 하나를 커밋한다. 변경 하나가 트랜잭션 하나다."""

    def apply(self, change: Change) -> None: ...


def apply_all(changes: Iterable[Change], store: Store) -> Counts:
    inserted = updated = deleted = 0
    for change in changes:
        store.apply(change)
        if change.kind == "insert":
            inserted += 1
        elif change.kind == "update":
            updated += 1
        else:
            deleted += 1
    return Counts(inserted, updated, deleted)
