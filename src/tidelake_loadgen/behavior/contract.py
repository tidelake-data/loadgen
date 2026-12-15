"""contracts bf667ae96644의 UserBehaviorEvent에서 생성했다. 직접 고치지 않는다.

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
