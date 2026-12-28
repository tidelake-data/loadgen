"""원천 변경 이력 파일의 한 줄(ENRICHOPS-R5). 원천 변경 명령이 쓰고 기대 행 계산이 읽는다.

한 줄은 JSON 객체 하나다.

    {"table": "products", "kind": "update", "key": "run-1-p-000001",
     "values": {"name": "상품 1", "category": "books", "price": 1000, "status": "ON_SALE"},
     "updated_at": 1797292800123456, "ordered_at": null}

시각은 DB가 정한 값이고 UTC 기준 마이크로초 정수다. 삭제 줄의 시각은 null이고 values는 지워지기 전의
값이다. 줄의 순서는 적용(커밋) 순서다. 이 형식은 loadgen과 메인 e2e만 쓴다(design 014 "계약 변경").
"""

import json
from dataclasses import dataclass
from typing import Final

Value = str | int

KINDS: Final = frozenset({"insert", "update", "delete"})
FIELDS: Final = ("table", "kind", "key", "values", "updated_at", "ordered_at")


class HistoryFormatError(ValueError):
    """이력 줄의 형식이 틀렸다."""


@dataclass(frozen=True, slots=True)
class HistoryEntry:
    """적용한 변경 하나. values는 키와 시각 컬럼을 뺀 컬럼의 이름과 값이다(테이블의 컬럼 순서)."""

    table: str
    kind: str
    key: str
    values: tuple[tuple[str, Value], ...]
    updated_at: int | None
    ordered_at: int | None

    def get(self, column: str) -> Value:
        for name, value in self.values:
            if name == column:
                return value
        raise HistoryFormatError(f"{self.table} {self.key}의 이력에 {column}이 없다")


def to_line(entry: HistoryEntry) -> str:
    """줄바꿈 없는 JSON 한 줄. 한글은 그대로 쓴다."""
    return json.dumps(
        {
            "table": entry.table,
            "kind": entry.kind,
            "key": entry.key,
            "values": dict(entry.values),
            "updated_at": entry.updated_at,
            "ordered_at": entry.ordered_at,
        },
        ensure_ascii=False,
    )


def _is_int(value: object) -> bool:
    # bool은 int의 하위 타입이라 따로 막는다.
    return isinstance(value, int) and not isinstance(value, bool)


def _time(found: dict[str, object], field: str) -> int | None:
    value = found[field]
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise HistoryFormatError(f"{field}는 정수나 null이어야 한다: {value!r}")


def _values(raw: object) -> tuple[tuple[str, Value], ...]:
    if not isinstance(raw, dict):
        raise HistoryFormatError(f"values는 객체여야 한다: {raw!r}")
    pairs: list[tuple[str, Value]] = []
    for name, value in raw.items():
        if not (isinstance(value, str) or _is_int(value)):
            raise HistoryFormatError(f"{name}의 값은 문자열이나 정수여야 한다: {value!r}")
        pairs.append((str(name), value))
    return tuple(pairs)


def _text(found: dict[str, object], field: str) -> str:
    value = found[field]
    if not isinstance(value, str):
        raise HistoryFormatError(f"{field}는 문자열이어야 한다: {value!r}")
    return value


def from_line(line: str) -> HistoryEntry:
    """to_line이 쓴 줄을 읽는다. 형식이 틀리면 HistoryFormatError다."""
    try:
        found = json.loads(line)
    except json.JSONDecodeError as error:
        raise HistoryFormatError(f"JSON이 아니다: {line[:80]!r}") from error
    if not isinstance(found, dict) or any(field not in found for field in FIELDS):
        raise HistoryFormatError(f"필드 {FIELDS}를 가진 객체여야 한다: {line[:80]!r}")
    kind = _text(found, "kind")
    if kind not in KINDS:
        raise HistoryFormatError(f"모르는 변경 종류다: {kind!r}")
    return HistoryEntry(
        table=_text(found, "table"),
        kind=kind,
        key=_text(found, "key"),
        values=_values(found["values"]),
        updated_at=_time(found, "updated_at"),
        ordered_at=_time(found, "ordered_at"),
    )
