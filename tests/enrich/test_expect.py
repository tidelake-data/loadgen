"""gold.category_activity_1m 기대 행 계산(ENRICHOPS-R7)의 검증. 입출력 없이 돈다.

입력은 R2~R5의 수용 기준(메인 레포 spec 014)과 같게 만든다. 시각은 2026-12-15 10:00(UTC)를 기준으로
한다.
"""

import json
import uuid

import pytest

from tidelake_loadgen.behavior import BehaviorEventType, UserBehaviorEvent
from tidelake_loadgen.behavior.contract import CategoryActivity1m
from tidelake_loadgen.enrich import UNKNOWN, ExpectedRow, Totals, expected_rows, to_json
from tidelake_loadgen.history import HistoryEntry

MINUTE_MS = 60_000
TEN = 1_797_328_800_000  # 2026-12-15T10:00:00Z, 분의 경계다


def at_us(minute: int, second: int = 0, micro: int = 0) -> int:
    """10:00에서 minute분 second초 micro마이크로초 뒤의 마이크로초 시각."""
    return (TEN + minute * MINUTE_MS + second * 1_000) * 1_000 + micro


def window(minute: int) -> int:
    return TEN + minute * MINUTE_MS


def product(
    key: str, category: str, price: int, at: int | None, kind: str = "update"
) -> HistoryEntry:
    values = (("name", key), ("category", category), ("price", price), ("status", "ON_SALE"))
    return HistoryEntry("products", kind, key, values, at, None)


def order(
    key: str,
    product_id: str,
    amount: int,
    ordered: int,
    *,
    status: str = "CREATED",
    kind: str = "insert",
) -> HistoryEntry:
    values = (
        ("customer_id", "c-1"),
        ("product_id", product_id),
        ("quantity", 1),
        ("amount", amount),
        ("status", status),
    )
    updated = None if kind == "delete" else ordered
    return HistoryEntry("orders", kind, key, values, updated, None if kind == "delete" else ordered)


def event(
    number: int,
    kind: BehaviorEventType,
    at_ms: int,
    product_id: str | None = "p-1",
    quantity: int | None = None,
) -> UserBehaviorEvent:
    return UserBehaviorEvent(
        event_id=str(uuid.UUID(int=number, version=4)),
        event_type=kind,
        occurred_at=at_ms,
        user_id="user-000001",
        session_id="session-1-000001-0",
        product_id=product_id,
        quantity=quantity,
        platform="WEB",
    )


def ms(minute: int, second: int = 0, milli: int = 0) -> int:
    return TEN + minute * MINUTE_MS + second * 1_000 + milli


def row(minute: int, category: str, **counts: int) -> ExpectedRow:
    return ExpectedRow(window_start=window(minute), category=category, totals=Totals(**counts))


# R2의 판: (10:00, 앞선 순서), (10:05, 나중 순서).
BOOKS_THEN_SPORTS = (
    product("p-1", "books", 1000, at_us(0), kind="insert"),
    product("p-1", "sports", 1000, at_us(5)),
)


def test_enrichops_r7_r2_the_version_at_a_time_is_the_latest_one_started_by_then() -> None:
    """[ENRICHOPS-R7] R2: 시각 T의 판은 시작이 T 이하인 판 가운데 나중에 적용된 것이다.

    없으면 UNKNOWN이다.
    """
    events = [
        event(1, "VIEW", ms(4, 59)),
        event(2, "VIEW", ms(5)),
        event(3, "VIEW", ms(-1, 59)),
    ]

    rows = expected_rows(events, BOOKS_THEN_SPORTS)

    assert rows == (
        row(-1, UNKNOWN, view_count=1, event_count=1),
        row(4, "books", view_count=1, event_count=1),
        row(5, "sports", view_count=1, event_count=1),
    )


def test_enrichops_r7_r2_application_order_wins_over_start_time() -> None:
    """[ENRICHOPS-R7] R2: 시작 시각이 같거나 뒤바뀌어도 나중에 적용된 판이 이긴다.

    이력의 줄 순서가 source_lsn의 순서다.
    """
    history = (
        product("p-1", "books", 1000, at_us(5), kind="insert"),
        product("p-1", "sports", 1000, at_us(5)),
        product("p-1", "beauty", 1000, at_us(3)),
    )

    rows = expected_rows([event(1, "CLICK", ms(4)), event(2, "CLICK", ms(6))], history)

    assert rows == (
        row(4, "beauty", click_count=1, event_count=1),
        row(6, "beauty", click_count=1, event_count=1),
    )


def test_enrichops_r7_r2_milliseconds_compare_with_microseconds_exactly() -> None:
    """[ENRICHOPS-R7] R2: 이벤트 시각(밀리초)은 1000을 곱해 판의 시작(마이크로초)과 비교한다."""
    history = (
        product("p-1", "books", 1000, at_us(0), kind="insert"),
        product("p-1", "sports", 1000, at_us(5, micro=500)),
    )

    rows = expected_rows([event(1, "VIEW", ms(5)), event(2, "VIEW", ms(5, milli=1))], history)

    assert rows == (
        row(5, "books", view_count=1, event_count=1),
        row(5, "sports", view_count=1, event_count=1),
    )


def test_enrichops_r7_r3_a_deleted_product_keeps_its_last_version() -> None:
    """[ENRICHOPS-R7] R3: 삭제는 판을 만들지도 지우지도 않는다.

    삭제 뒤의 이벤트에는 마지막 판이 붙는다.
    """
    history = (*BOOKS_THEN_SPORTS, product("p-1", "sports", 1000, None, kind="delete"))

    rows = expected_rows([event(1, "VIEW", ms(9))], history)

    assert rows == (row(9, "sports", view_count=1, event_count=1),)


def test_enrichops_r7_r4_add_amount_uses_the_price_at_the_event_time() -> None:
    """[ENRICHOPS-R7] R4: 담은 금액은 담은 시각의 가격으로 계산한다.

    10:05에 가격이 1000에서 2000이 되면 수량 2의 담기는 10:04에 2000, 10:06에 4000이다.

    REMOVE_FROM_CART는 이벤트 수에만 들고, 상품 없는 이벤트는 빠진다.
    """
    history = (
        product("p-1", "books", 1000, at_us(0), kind="insert"),
        product("p-1", "books", 2000, at_us(5)),
    )
    events = [
        event(1, "ADD_TO_CART", ms(4), quantity=2),
        event(2, "ADD_TO_CART", ms(6), quantity=2),
        event(3, "REMOVE_FROM_CART", ms(6), quantity=1),
        event(4, "VIEW", ms(6), product_id=None),
    ]

    rows = expected_rows(events, history)

    assert rows == (
        row(4, "books", add_to_cart_count=1, add_amount=2000, event_count=1),
        row(6, "books", add_to_cart_count=1, add_amount=4000, event_count=2),
    )


def test_enrichops_r7_r4_unknown_products_count_with_price_zero() -> None:
    """[ENRICHOPS-R7] R4: 이력에 없는 상품(쏠림 상품 포함)은 UNKNOWN이고 담은 금액은 0이다."""
    rows = expected_rows([event(1, "ADD_TO_CART", ms(1), "product-hot", 3)], BOOKS_THEN_SPORTS)

    assert rows == (row(1, UNKNOWN, add_to_cart_count=1, event_count=1),)


def test_enrichops_r7_r5_orders_count_by_their_final_state_at_the_order_time() -> None:
    """[ENRICHOPS-R7] R5: 주문은 마지막 상태로 센다. 취소되거나 삭제된 주문은 빠진다.

    구간과 category는 ordered_at으로 정한다. 주문 뒤에 상품 category가 바뀌어도 그대로다.
    """
    history = (
        *BOOKS_THEN_SPORTS,
        order("o-1", "p-1", 3000, at_us(2)),
        order("o-2", "p-1", 5000, at_us(2, 30)),
        order("o-2", "p-1", 5000, at_us(2, 30), status="CANCELLED", kind="update"),
        order("o-3", "p-1", 7000, at_us(6)),
        order("o-3", "p-1", 7000, at_us(6), status="PAID", kind="update"),
        order("o-4", "p-1", 9000, at_us(6)),
        order("o-4", "p-1", 9000, at_us(6), kind="delete"),
        order("o-5", "p-9", 1100, at_us(7)),
    )

    rows = expected_rows([], history)

    assert rows == (
        row(2, "books", order_count=1, order_amount=3000),
        row(6, "sports", order_count=1, order_amount=7000),
        row(7, UNKNOWN, order_count=1, order_amount=1100),
    )


def test_enrichops_r7_r6_a_category_change_moves_counts_to_the_new_row() -> None:
    """[ENRICHOPS-R7] R6: category가 구간 안에서 바뀌면 옛 category 행과 새 행이 함께 있다."""
    history = (
        product("p-1", "books", 1000, at_us(0), kind="insert"),
        product("p-1", "sports", 1000, at_us(3, 30)),
    )
    events = [
        event(1, "VIEW", ms(3, 10)),
        event(2, "VIEW", ms(3, 40)),
        event(3, "CLICK", ms(3, 50)),
    ]

    rows = expected_rows(events, history)

    assert rows == (
        row(3, "books", view_count=1, event_count=1),
        row(3, "sports", view_count=1, click_count=1, event_count=2),
    )


def test_enrichops_r7_values_do_not_depend_on_event_order_or_duplicates() -> None:
    """[ENRICHOPS-R7] 이벤트의 순서가 달라도, 같은 event_id가 다시 와도 같은 행이다.

    silver는 같은 event_id를 하나만 남긴다.
    """
    events = [event(n, "VIEW", ms(n % 7)) for n in range(1, 40)]

    forward = expected_rows(events, BOOKS_THEN_SPORTS)
    backward = expected_rows([*reversed(events), events[0], events[5]], BOOKS_THEN_SPORTS)

    assert forward == backward
    assert sum(found.totals.event_count for found in forward) == 39


def test_enrichops_r7_rows_with_only_zeros_are_left_out_and_empty_input_gives_none() -> None:
    """[ENRICHOPS-R7] 모든 건수가 0인 행은 내지 않는다. 입력이 없으면 행도 없다."""
    history = (*BOOKS_THEN_SPORTS, order("o-1", "p-1", 3000, at_us(2), status="CANCELLED"))

    assert expected_rows([], history) == ()
    assert expected_rows([], []) == ()


def test_enrichops_r7_a_product_change_without_a_time_is_refused() -> None:
    """[ENRICHOPS-R7] 삽입·수정 줄에 시각이 없으면 판의 시작을 알 수 없어 계산하지 않는다."""
    with pytest.raises(ValueError, match="updated_at"):
        expected_rows([], [product("p-1", "books", 1000, None, kind="insert")])


def test_enrichops_r7_file_rows_follow_the_contract_fields_without_the_version() -> None:
    """[ENRICHOPS-R7] 파일의 행은 계약의 필드 순서를 따르고 버전 컬럼(emitted_at)은 뺀다.

    emitted_at은 잡이 내보낸 처리 시각이라 미리 알 수 없다. e2e는 이 컬럼을 비교하지 않는다.
    """
    rows = expected_rows([event(1, "ADD_TO_CART", ms(4), quantity=2)], BOOKS_THEN_SPORTS)

    written = json.loads(to_json(rows))

    contract_fields = list(CategoryActivity1m.__annotations__)
    assert list(written) == ["gold.category_activity_1m"]
    [only] = written["gold.category_activity_1m"]
    assert list(only) == [field for field in contract_fields if field != "emitted_at"]
    assert only == {
        "window_start": window(4),
        "category": "books",
        "view_count": 0,
        "click_count": 0,
        "add_to_cart_count": 1,
        "add_amount": 2000,
        "event_count": 1,
        "order_count": 0,
        "order_amount": 0,
    }


def test_enrichops_r7_a_text_price_or_an_order_without_its_time_is_refused() -> None:
    """[ENRICHOPS-R7] 가격이 정수가 아니거나 주문 줄에 ordered_at이 없으면 계산하지 않는다."""
    text_price = HistoryEntry(
        "products", "insert", "p-1", (("category", "books"), ("price", "1000")), at_us(0), None
    )
    timeless = HistoryEntry(
        "orders",
        "insert",
        "o-1",
        (("product_id", "p-1"), ("amount", 1), ("status", "PAID")),
        1,
        None,
    )

    with pytest.raises(ValueError, match="price"):
        expected_rows([], [text_price])
    with pytest.raises(ValueError, match="ordered_at"):
        expected_rows([], [timeless])
