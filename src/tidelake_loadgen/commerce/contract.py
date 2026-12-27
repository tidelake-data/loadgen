"""contracts ac654eb7b2fb의 sources.toml과 변경 레코드에서 생성했다. 직접 고치지 않는다.

다시 만들기: uv run python tools/generate_types.py
"""

from typing import Final, TypedDict


class ProductChange(TypedDict):
    product_id: str
    name: str
    category: str
    price: int
    status: str
    updated_at: str
    op: str | None
    source_lsn: int | None
    source_ts_ms: int | None


class CustomerChange(TypedDict):
    customer_id: str
    grade: str
    region: str
    status: str
    updated_at: str
    op: str | None
    source_lsn: int | None
    source_ts_ms: int | None


class OrderChange(TypedDict):
    order_id: str
    customer_id: str
    product_id: str
    quantity: int
    amount: int
    status: str
    ordered_at: str
    updated_at: str
    op: str | None
    source_lsn: int | None
    source_ts_ms: int | None


# 원천 테이블 → 그 변경을 싣는 토픽(sources.toml).
CHANGE_TOPICS: Final = {
    "products": "commerce.cdc.products.v1",
    "customers": "commerce.cdc.customers.v1",
    "orders": "commerce.cdc.orders.v1",
}

# 원천 테이블 → 계약의 컬럼(테이블의 컬럼 순서).
SOURCE_COLUMNS: Final = {
    "products": ("product_id", "name", "category", "price", "status", "updated_at"),
    "customers": ("customer_id", "grade", "region", "status", "updated_at"),
    "orders": (
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "amount",
        "status",
        "ordered_at",
        "updated_at",
    ),
}
