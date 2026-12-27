"""행동 이벤트 열을 만든다. 입출력, 시계, 전역 난수를 쓰지 않는다."""

import random
import uuid
from collections.abc import Iterator

from tidelake_loadgen.behavior.contract import BehaviorEventType, Platform, UserBehaviorEvent
from tidelake_loadgen.behavior.model import Plan

# 조회가 가장 많고 장바구니가 가장 적은, 커머스에서 흔한 비율.
EVENT_TYPES: tuple[BehaviorEventType, ...] = ("VIEW", "CLICK", "ADD_TO_CART", "REMOVE_FROM_CART")
EVENT_WEIGHTS = (70, 20, 8, 2)
PLATFORMS: tuple[Platform, ...] = ("WEB", "IOS", "ANDROID")
CART_EVENTS = frozenset({"ADD_TO_CART", "REMOVE_FROM_CART"})
SESSIONS_PER_USER = 3
MAX_QUANTITY = 5
UUID_BITS = 128


def generate(plan: Plan) -> Iterator[UserBehaviorEvent]:
    """계획대로 이벤트를 차례로 만든다. 같은 계획이면 같은 열이 나온다(INGEST-R11)."""
    # 암호용이 아니라 재현할 수 있는 테스트 데이터를 만드는 난수다.
    rng = random.Random(plan.seed)  # noqa: S311
    offset_ms = 0
    for _ in range(plan.count):
        user = rng.randrange(plan.users)
        event_type = rng.choices(EVENT_TYPES, EVENT_WEIGHTS)[0]
        in_cart = event_type in CART_EVENTS
        yield UserBehaviorEvent(
            event_id=str(uuid.UUID(int=rng.getrandbits(UUID_BITS), version=4)),
            event_type=event_type,
            # 기준 시각은 더하기만 한다. 기준 시각을 바꿔도 나머지 값은 달라지지 않는다.
            occurred_at=plan.base_time_ms + offset_ms,
            user_id=f"user-{user:06d}",
            # 시드를 넣어 실행마다 새 방문이 되게 한다. 다른 실행과 번호가 겹치면 gold 잡이
            # 끝난 방문의 뒤늦은 이벤트로 보고 집계에 넣지 않는다(메인 레포 GOLD-R4).
            session_id=f"session-{plan.seed}-{user:06d}-{rng.randrange(SESSIONS_PER_USER)}",
            product_id=_product(plan, rng),
            quantity=rng.randint(1, MAX_QUANTITY) if in_cart else None,
            platform=rng.choice(PLATFORMS),
        )
        offset_ms += rng.randint(0, 2 * plan.mean_interval_ms)


def _product(plan: Plan, rng: random.Random) -> str:
    """목록이 있으면 목록에서, 없으면 번호에서 고른다.

    난수를 한 번 쓰는 것은 같아 다른 값이 그대로다.
    """
    if plan.product_ids:
        return plan.product_ids[rng.randrange(len(plan.product_ids))]
    return f"product-{rng.randrange(plan.products):04d}"
