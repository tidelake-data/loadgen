"""contracts 0864cc09a6c8의 UserBehaviorEvent에서 생성했다. 직접 고치지 않는다.

다시 만들기: uv run python tools/generate_types.py
"""

from typing import Final, Literal, TypedDict

TOPIC: Final = "commerce.behavior.v1"
KEY_FIELD: Final = "user_id"
SUBJECT: Final = "commerce.behavior.v1-value"

BehaviorEventType = Literal["UNKNOWN", "VIEW", "CLICK", "ADD_TO_CART", "REMOVE_FROM_CART"]

Platform = Literal["UNKNOWN", "WEB", "IOS", "ANDROID"]


class UserBehaviorEvent(TypedDict):
    event_id: str
    event_type: BehaviorEventType
    occurred_at: int
    user_id: str
    session_id: str
    product_id: str | None
    quantity: int | None
    platform: Platform


class BehaviorCount1m(TypedDict):
    window_start: int
    event_type: str
    platform: str
    event_count: int


class ProductActivity1m(TypedDict):
    window_start: int
    product_id: str
    view_count: int
    click_count: int
    add_to_cart_count: int
    remove_from_cart_count: int
    add_quantity: int
    remove_quantity: int
    event_count: int


class SessionFunnel(TypedDict):
    session_id: str
    event_count: int
    first_event_at: int
    last_event_at: int
    first_view_at: int | None
    first_click_at: int | None
    first_add_to_cart_at: int | None


# 테이블 이름 → 한 행을 가리키는 키 필드(tables.toml).
TABLE_KEYS: Final = {
    "gold.behavior_counts_1m": ("window_start", "event_type", "platform"),
    "gold.product_activity_1m": ("window_start", "product_id"),
    "gold.session_funnel": ("session_id",),
}
