"""gold 기대 값의 검증(INGEST-R19). 입출력 없이 돈다."""

import json
import uuid

from tidelake_loadgen.behavior import (
    DUPLICATE,
    HOT_PRODUCT,
    MISSING_PRODUCT,
    VALID,
    FaultRates,
    Message,
    Plan,
    UserBehaviorEvent,
    aggregate,
    expect,
    generate,
    inject,
    to_json,
)
from tidelake_loadgen.behavior.contract import (
    TABLE_KEYS,
    BehaviorCount1m,
    BehaviorEventType,
    Platform,
    ProductActivity1m,
    SessionFunnel,
)

BASE = 1_797_292_800_000  # 분의 경계다
SECOND_MS = 1_000
MINUTE_MS = 60_000
LATE_AT = BASE - 15 * MINUTE_MS + 5 * SECOND_MS
ALL = FaultRates(
    duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001, skew=0.5, late=0.05
)


def event(
    number: int,
    event_type: BehaviorEventType,
    at: int,
    *,
    session: str = "s1",
    product: str | None = "p1",
    quantity: int | None = None,
    platform: Platform = "WEB",
) -> UserBehaviorEvent:
    return UserBehaviorEvent(
        event_id=str(uuid.UUID(int=number, version=4)),
        event_type=event_type,
        occurred_at=at,
        user_id="user-000001",
        session_id=session,
        product_id=product,
        quantity=quantity,
        platform=platform,
    )


# 두 분에 걸친 세션 하나(s1)와, 15분 늦은 조회와 상품 없는 조회를 가진 세션 하나(s2).
VIEW = event(1, "VIEW", BASE + 1 * SECOND_MS)
CLICK = event(2, "CLICK", BASE + 2 * SECOND_MS)
ADD = event(3, "ADD_TO_CART", BASE + 61 * SECOND_MS, quantity=3, platform="IOS")
REMOVE = event(4, "REMOVE_FROM_CART", BASE + 62 * SECOND_MS, quantity=1, platform="IOS")
LATE_VIEW = event(5, "VIEW", LATE_AT, session="s2", product="p2")
BARE_VIEW = event(6, "VIEW", BASE + 3 * SECOND_MS, session="s2", product=None)
SAMPLE = [VIEW, CLICK, ADD, REMOVE, LATE_VIEW, BARE_VIEW]


def mixed(rates: FaultRates = ALL, count: int = 10_000, seed: int = 7) -> list[Message]:
    events = list(generate(Plan(seed=seed, count=count, base_time_ms=BASE)))
    return inject(events, rates, seed, BASE)


def test_ingest_r19_counts_group_by_minute_type_and_platform() -> None:
    """[INGEST-R19] 종류·플랫폼별 건수는 발생 시각이 속한 1분, event_type, platform으로 묶는다."""
    rows = aggregate(SAMPLE).behavior_counts_1m

    assert rows == (
        BehaviorCount1m(
            window_start=BASE - 15 * MINUTE_MS, event_type="VIEW", platform="WEB", event_count=1
        ),
        BehaviorCount1m(window_start=BASE, event_type="CLICK", platform="WEB", event_count=1),
        BehaviorCount1m(window_start=BASE, event_type="VIEW", platform="WEB", event_count=2),
        BehaviorCount1m(
            window_start=BASE + MINUTE_MS, event_type="ADD_TO_CART", platform="IOS", event_count=1
        ),
        BehaviorCount1m(
            window_start=BASE + MINUTE_MS,
            event_type="REMOVE_FROM_CART",
            platform="IOS",
            event_count=1,
        ),
    )


def test_ingest_r19_product_activity_counts_types_and_sums_quantities() -> None:
    """[INGEST-R19] 상품별 값은 종류별 건수와 수량의 합이고, 상품 없는 이벤트는 세지 않는다."""
    rows = aggregate(SAMPLE).product_activity_1m

    assert rows == (
        ProductActivity1m(
            window_start=BASE - 15 * MINUTE_MS,
            product_id="p2",
            view_count=1,
            click_count=0,
            add_to_cart_count=0,
            remove_from_cart_count=0,
            add_quantity=0,
            remove_quantity=0,
            event_count=1,
        ),
        ProductActivity1m(
            window_start=BASE,
            product_id="p1",
            view_count=1,
            click_count=1,
            add_to_cart_count=0,
            remove_from_cart_count=0,
            add_quantity=0,
            remove_quantity=0,
            event_count=2,
        ),
        ProductActivity1m(
            window_start=BASE + MINUTE_MS,
            product_id="p1",
            view_count=0,
            click_count=0,
            add_to_cart_count=1,
            remove_from_cart_count=1,
            add_quantity=3,
            remove_quantity=1,
            event_count=2,
        ),
    )


def test_ingest_r19_session_funnel_keeps_the_first_time_of_each_step() -> None:
    """[INGEST-R19] 세션 값은 이벤트 수, 첫·마지막 시각, 단계별 첫 시각(없으면 null)이다."""
    rows = aggregate(SAMPLE).session_funnel

    assert rows == (
        SessionFunnel(
            session_id="s1",
            event_count=4,
            first_event_at=BASE + 1 * SECOND_MS,
            last_event_at=BASE + 62 * SECOND_MS,
            first_view_at=BASE + 1 * SECOND_MS,
            first_click_at=BASE + 2 * SECOND_MS,
            first_add_to_cart_at=BASE + 61 * SECOND_MS,
        ),
        SessionFunnel(
            session_id="s2",
            event_count=2,
            first_event_at=LATE_AT,
            last_event_at=BASE + 3 * SECOND_MS,
            first_view_at=LATE_AT,
            first_click_at=None,
            first_add_to_cart_at=None,
        ),
    )


def test_ingest_r19_values_do_not_depend_on_arrival_order() -> None:
    """[INGEST-R19] 이벤트가 어떤 순서로 와도 기대 값은 같다."""
    assert aggregate(list(reversed(SAMPLE))) == aggregate(SAMPLE)


def test_ingest_r19_no_events_give_empty_tables() -> None:
    """[INGEST-R19] 이벤트가 없으면 세 테이블 모두 비어 있다."""
    gold = aggregate([])

    assert (gold.behavior_counts_1m, gold.product_activity_1m, gold.session_funnel) == ((), (), ())


def test_ingest_r19_only_events_expected_in_silver_are_counted() -> None:
    """[INGEST-R19] 다시 보낸 메시지와 격리될 메시지는 gold 기대 값에 들어가지 않는다."""
    broken = event(7, "CLICK", BASE, product=None)
    messages = [
        *(Message(key=e["user_id"], verdict=VALID, event=e) for e in SAMPLE),
        Message(key="user-000001", verdict=DUPLICATE, event=VIEW),
        Message(key="user-000001", verdict=MISSING_PRODUCT, event=broken),
    ]

    assert expect(messages).gold == aggregate(SAMPLE)


def test_ingest_r19_count_sums_equal_the_silver_events() -> None:
    """[INGEST-R19] gold.behavior_counts_1m의 건수 합은 silver에 있어야 할 event_id 수와 같다."""
    expected = expect(mixed())

    silver = len(expected.silver_event_ids)
    assert silver == 9_790
    assert sum(row["event_count"] for row in expected.gold.behavior_counts_1m) == silver
    assert sum(row["event_count"] for row in expected.gold.session_funnel) == silver
    # 만든 이벤트는 모두 상품을 가지므로 상품별 건수의 합도 같다.
    assert sum(row["event_count"] for row in expected.gold.product_activity_1m) == silver


def test_ingest_r19_skew_and_late_events_show_up_in_the_values() -> None:
    """[INGEST-R19] 몰린 상품의 건수와 늦은 이벤트의 구간이 기대 값에 그대로 나타난다."""
    gold = expect(mixed()).gold

    hot = sum(r["event_count"] for r in gold.product_activity_1m if r["product_id"] == HOT_PRODUCT)
    past = sum(r["event_count"] for r in gold.behavior_counts_1m if r["window_start"] < BASE)
    assert hot == 5_000
    assert past == 500


def test_ingest_r19_rows_are_unique_and_sorted_by_key() -> None:
    """[INGEST-R19] 테이블마다 키 하나에 행 하나이고, 행은 키 순서로 놓인다."""
    gold = expect(mixed()).gold
    tables = {
        "gold.behavior_counts_1m": gold.behavior_counts_1m,
        "gold.product_activity_1m": gold.product_activity_1m,
        "gold.session_funnel": gold.session_funnel,
    }

    for name, rows in tables.items():
        keys = [tuple(dict(row)[field] for field in TABLE_KEYS[name]) for row in rows]
        assert keys == sorted(set(keys))
        assert all(row["event_count"] >= 1 for row in rows)


def test_ingest_r19_file_has_the_three_tables_with_contract_fields() -> None:
    """[INGEST-R19] 기대 결과 파일의 gold에 세 테이블이 있고 행의 필드는 계약과 같다."""
    loaded = json.loads(to_json(expect(mixed(count=1_000))))

    assert set(loaded) == {"sent", "silver_event_ids", "quarantined", "duplicates", "gold"}
    gold = loaded["gold"]
    assert set(gold) == {"behavior_counts_1m", "product_activity_1m", "session_funnel"}
    assert list(gold["behavior_counts_1m"][0]) == list(BehaviorCount1m.__annotations__)
    assert list(gold["product_activity_1m"][0]) == list(ProductActivity1m.__annotations__)
    assert list(gold["session_funnel"][0]) == list(SessionFunnel.__annotations__)


def test_ingest_r19_same_seed_rates_and_base_time_give_the_same_values() -> None:
    """[INGEST-R19] 시드, 비율, 기준 시각이 같으면 gold 기대 값이 같고, 시드가 다르면 다르다."""
    first = json.loads(to_json(expect(mixed(count=1_000, seed=3))))["gold"]
    again = json.loads(to_json(expect(mixed(count=1_000, seed=3))))["gold"]
    other = json.loads(to_json(expect(mixed(count=1_000, seed=4))))["gold"]

    assert first == again
    assert first != other
