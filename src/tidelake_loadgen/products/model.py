"""상품 변경의 값 객체."""

from dataclasses import dataclass
from typing import Literal

Kind = Literal["insert", "update", "delete"]


@dataclass(frozen=True, slots=True)
class Product:
    """원천 테이블 products의 한 행. 수정 시각은 DB가 변경을 받을 때 정한다."""

    product_id: str
    name: str
    category: str
    price: int
    status: str


@dataclass(frozen=True, slots=True)
class Change:
    """행 하나에 대한 변경. 삭제의 product는 지워지기 전의 값이다."""

    kind: Kind
    product: Product


@dataclass(frozen=True, slots=True)
class Mix:
    """삽입·수정·삭제의 비율. 합이 1이 아니어도 된다(서로의 비로 쓴다)."""

    insert: float = 0.3
    update: float = 0.6
    delete: float = 0.1


@dataclass(frozen=True, slots=True)
class Counts:
    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted
