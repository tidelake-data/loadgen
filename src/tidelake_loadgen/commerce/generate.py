"""원천 테이블 셋의 변경을 만든다(CDC-R9, R11).

입출력이 없고, 시드가 같으면 같은 변경 열을 만든다.
"""

import random
from collections.abc import Iterator

from tidelake_loadgen.commerce.model import TABLES, Change, Kind, Mix, Row, Table

CATEGORIES = ("books", "fashion", "electronics", "grocery", "beauty", "sports")
PRODUCT_STATUSES = ("ON_SALE", "SOLD_OUT", "HIDDEN")
PRICE_UNIT = 100
MAX_PRICE_UNITS = 5_000

GRADES = ("BASIC", "SILVER", "GOLD", "VIP")
REGIONS = ("seoul", "gyeonggi", "busan", "daegu", "gwangju", "jeju")
CUSTOMER_STATUSES = ("ACTIVE", "DORMANT", "WITHDRAWN")

ORDER_STATUSES = ("CREATED", "PAID", "SHIPPED", "CANCELLED")
MAX_QUANTITY = 5

# 키에 들어가는 테이블 표시. 한 접두사로 만든 세 테이블의 키가 서로 구분된다.
KEY_MARK: dict[Table, str] = {"products": "p", "customers": "c", "orders": "o"}

Live = dict[Table, list[Row]]


def _key(table: Table, prefix: str, number: int) -> str:
    return f"{prefix}-{KEY_MARK[table]}-{number:06d}"


def _new(table: Table, prefix: str, number: int, rng: random.Random, live: Live) -> Row:
    key = _key(table, prefix, number)
    if table == "products":
        return Row(
            table,
            key,
            (
                ("name", f"상품 {number}"),
                ("category", rng.choice(CATEGORIES)),
                ("price", rng.randint(1, MAX_PRICE_UNITS) * PRICE_UNIT),
                ("status", "ON_SALE"),
            ),
        )
    if table == "customers":
        return Row(
            table,
            key,
            (("grade", "BASIC"), ("region", rng.choice(REGIONS)), ("status", "ACTIVE")),
        )
    # 지금 있는 회원과 상품에서 고른다(CDC-R11). 금액은 주문할 때의 가격으로 정해 둔다.
    customer = rng.choice(live["customers"])
    product = rng.choice(live["products"])
    quantity = rng.randint(1, MAX_QUANTITY)
    return Row(
        table,
        key,
        (
            ("customer_id", customer.key),
            ("product_id", product.key),
            ("quantity", quantity),
            ("amount", product.number("price") * quantity),
            ("status", "CREATED"),
        ),
    )


def _other(choices: tuple[str, ...], current: object, rng: random.Random) -> str:
    return rng.choice([choice for choice in choices if choice != current])


def _changed(row: Row, rng: random.Random) -> Row:
    """값 하나를 바꾼 행. 앞의 값과 반드시 다르다. 키와 주문이 가리키는 대상은 그대로다."""
    if row.table == "orders":
        return row.replaced("status", _other(ORDER_STATUSES, row.get("status"), rng))
    if row.table == "customers":
        if rng.random() < 0.5:
            return row.replaced("grade", _other(GRADES, row.get("grade"), rng))
        return row.replaced("status", _other(CUSTOMER_STATUSES, row.get("status"), rng))
    # 상품은 status, category, 가격 가운데 하나를 같은 비율로 바꾼다. category가 바뀌어야
    # 이벤트에 붙는 상품 정보가 시점에 따라 달라지는지 검증할 수 있다(ENRICHOPS-R8).
    pick = rng.random()
    if pick < 1 / 3:
        return row.replaced("status", _other(PRODUCT_STATUSES, row.get("status"), rng))
    if pick < 2 / 3:
        return row.replaced("category", _other(CATEGORIES, row.get("category"), rng))
    price = row.number("price")
    step = rng.randint(1, 50) * PRICE_UNIT
    return row.replaced("price", price + step if price <= step else price - step)


def _must_insert(table: Table, kind: Kind, rows: list[Row]) -> bool:
    """고치거나 지울 행이 없으면 넣는다. 상품과 회원은 마지막 하나를 지우지 않고 대신 넣는다.

    주문이 가리킬 상품과 회원이 언제나 하나는 있어야 하기 때문이다(CDC-R11).
    """
    if kind == "insert" or not rows:
        return True
    return kind == "delete" and table != "orders" and len(rows) == 1


def changes(count: int, seed: int, mix: Mix, prefix: str) -> Iterator[Change]:
    """테이블마다 변경 count건을 적용할 순서대로 만든다. 상품, 회원, 주문 순으로 한 건씩 돌아간다.

    이 실행이 넣은 행만 고치고 지운다. 그래서 다른 행이 있는 테이블에도 적용할 수 있다.
    """
    weights = (mix.insert, mix.update, mix.delete)
    if min(weights) < 0 or sum(weights) <= 0:
        raise ValueError(f"비율은 0 이상이고 하나는 0보다 커야 한다(받은 값: {weights})")
    rng = random.Random(seed)  # noqa: S311  # 재현할 수 있는 부하를 만드는 난수다. 보안 용도가 아니다
    kinds: tuple[Kind, ...] = ("insert", "update", "delete")
    live: Live = {table: [] for table in TABLES}
    created = dict.fromkeys(TABLES, 0)
    for _ in range(count):
        for table in TABLES:
            kind = rng.choices(kinds, weights)[0]
            rows = live[table]
            if _must_insert(table, kind, rows):
                created[table] += 1
                row = _new(table, prefix, created[table], rng, live)
                rows.append(row)
                yield Change("insert", row)
                continue
            index = rng.randrange(len(rows))
            if kind == "update":
                rows[index] = _changed(rows[index], rng)
                yield Change("update", rows[index])
            else:
                # 순서는 의미가 없으므로 끝의 것을 그 자리로 옮겨 한 번에 뺀다.
                rows[index], rows[-1] = rows[-1], rows[index]
                yield Change("delete", rows.pop())
