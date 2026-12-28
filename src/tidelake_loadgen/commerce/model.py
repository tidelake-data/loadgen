"""원천 테이블 변경의 값 객체."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

Kind = Literal["insert", "update", "delete"]
Table = Literal["products", "customers", "orders"]
Value = str | int

# 한 바퀴에 이 순서로 한 건씩 만든다. 주문이 마지막이라 가리킬 상품과 회원이 먼저 있다(CDC-R11).
TABLES: tuple[Table, ...] = ("products", "customers", "orders")

KEY_COLUMN: Mapping[Table, str] = {
    "products": "product_id",
    "customers": "customer_id",
    "orders": "order_id",
}

# DB가 변경을 받을 때 정하는 시각 컬럼. 넣을 때는 모두, 고칠 때는 updated_at만 지금 시각이 된다.
INSERT_TIME_COLUMNS: Mapping[Table, tuple[str, ...]] = {
    "products": ("updated_at",),
    "customers": ("updated_at",),
    "orders": ("ordered_at", "updated_at"),
}
UPDATE_TIME_COLUMN = "updated_at"
# 넣거나 고친 뒤 `RETURNING`으로 돌려받는 시각 컬럼(ENRICHOPS-R5). 주문의 ordered_at은 고쳐도
# 그대로지만
# 한 줄만 읽어도 주문의 시각을 알 수 있게 수정에서도 돌려받는다.
RETURNED_TIME_COLUMNS: Mapping[Table, tuple[str, ...]] = INSERT_TIME_COLUMNS


@dataclass(frozen=True, slots=True)
class Row:
    """원천 테이블의 한 행.

    values는 기본 키와 시각 컬럼을 뺀 컬럼의 이름과 값이다(테이블의 컬럼 순서).
    """

    table: Table
    key: str
    values: tuple[tuple[str, Value], ...]

    def get(self, column: str) -> Value:
        for name, value in self.values:
            if name == column:
                return value
        raise KeyError(column)

    def number(self, column: str) -> int:
        """정수 컬럼의 값. 문자 컬럼이면 오류다."""
        value = self.get(column)
        if not isinstance(value, int):
            raise TypeError(f"{self.table}.{column}은 정수 컬럼이 아니다")
        return value

    def replaced(self, column: str, value: Value) -> "Row":
        """컬럼 하나의 값이 바뀐 새 행. 없는 컬럼이면 오류다."""
        self.get(column)
        return Row(
            self.table,
            self.key,
            tuple((name, value if name == column else old) for name, old in self.values),
        )


@dataclass(frozen=True, slots=True)
class Stamp:
    """DB가 변경을 받으며 정한 시각(UTC 기준 마이크로초). 삭제에는 없다(ENRICHOPS-R5)."""

    updated_at: int | None = None
    ordered_at: int | None = None


@dataclass(frozen=True, slots=True)
class Change:
    """행 하나에 대한 변경. 삭제의 row는 지워지기 전의 값이다."""

    kind: Kind
    row: Row


@dataclass(frozen=True, slots=True)
class Mix:
    """삽입·수정·삭제의 비율. 합이 1이 아니어도 된다(서로의 비로 쓴다)."""

    insert: float = 0.3
    update: float = 0.6
    delete: float = 0.1


ColumnAction = Literal["add", "drop"]


@dataclass(frozen=True, slots=True)
class ColumnChange:
    """원천 테이블에 계약에 없는 컬럼 하나를 더하거나 지운다(CDCOPS-R6).

    타입은 text, null 허용으로 고정한다.
    """

    action: ColumnAction
    table: Table
    column: str


@dataclass(frozen=True, slots=True)
class Counts:
    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted

    def plus(self, kind: Kind) -> "Counts":
        return Counts(
            self.inserted + (kind == "insert"),
            self.updated + (kind == "update"),
            self.deleted + (kind == "delete"),
        )
