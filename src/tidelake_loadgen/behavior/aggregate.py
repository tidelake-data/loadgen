"""silver에 있어야 할 이벤트에서 gold 세 테이블의 기대 값을 계산한다(INGEST-R19). 입출력 없음.

파이프라인의 집계와 따로 구현해 둘을 맞대어 보려는 것이다.
규칙은 메인 레포 spec 005의 GOLD-R2~R4와 같다.
"""

import collections
from collections.abc import Iterable, Sequence

from tidelake_loadgen.behavior.contract import (
    BehaviorCount1m,
    ProductActivity1m,
    SessionFunnel,
    UserBehaviorEvent,
)
from tidelake_loadgen.behavior.model import Gold

# 구간의 길이. 잡의 기본 설정(1분)과 같아야 한다.
WINDOW_MS = 60_000


def aggregate(events: Iterable[UserBehaviorEvent]) -> Gold:
    """이벤트를 구간·종류·플랫폼, 구간·상품, 세션으로 묶은 값을 키 순서로 돌려준다."""
    counts: collections.Counter[tuple[int, str, str]] = collections.Counter()
    by_product: dict[tuple[int, str], list[UserBehaviorEvent]] = collections.defaultdict(list)
    by_session: dict[str, list[UserBehaviorEvent]] = collections.defaultdict(list)
    for event in events:
        window = event["occurred_at"] - event["occurred_at"] % WINDOW_MS
        counts[(window, event["event_type"], event["platform"])] += 1
        product = event["product_id"]
        if product is not None:
            by_product[(window, product)].append(event)
        by_session[event["session_id"]].append(event)
    return Gold(
        behavior_counts_1m=tuple(
            BehaviorCount1m(
                window_start=window, event_type=kind, platform=platform, event_count=count
            )
            for (window, kind, platform), count in sorted(counts.items())
        ),
        product_activity_1m=tuple(
            _product_row(window, product, group)
            for (window, product), group in sorted(by_product.items())
        ),
        session_funnel=tuple(
            _session_row(session, group) for session, group in sorted(by_session.items())
        ),
    )


def _product_row(
    window: int, product: str, events: Sequence[UserBehaviorEvent]
) -> ProductActivity1m:
    kinds = collections.Counter(event["event_type"] for event in events)
    return ProductActivity1m(
        window_start=window,
        product_id=product,
        view_count=kinds["VIEW"],
        click_count=kinds["CLICK"],
        add_to_cart_count=kinds["ADD_TO_CART"],
        remove_from_cart_count=kinds["REMOVE_FROM_CART"],
        add_quantity=_quantity(events, "ADD_TO_CART"),
        remove_quantity=_quantity(events, "REMOVE_FROM_CART"),
        event_count=len(events),
    )


def _quantity(events: Iterable[UserBehaviorEvent], kind: str) -> int:
    return sum(event["quantity"] or 0 for event in events if event["event_type"] == kind)


def _session_row(session: str, events: Sequence[UserBehaviorEvent]) -> SessionFunnel:
    times = [event["occurred_at"] for event in events]
    return SessionFunnel(
        session_id=session,
        event_count=len(events),
        first_event_at=min(times),
        last_event_at=max(times),
        first_view_at=_first(events, "VIEW"),
        first_click_at=_first(events, "CLICK"),
        first_add_to_cart_at=_first(events, "ADD_TO_CART"),
    )


def _first(events: Iterable[UserBehaviorEvent], kind: str) -> int | None:
    """그 종류의 이벤트 가운데 가장 이른 발생 시각. 도착 순서가 아니라 발생 시각으로 정한다."""
    return min(
        (event["occurred_at"] for event in events if event["event_type"] == kind), default=None
    )
