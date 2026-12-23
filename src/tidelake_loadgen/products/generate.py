"""상품 변경을 만든다(CDC-R9). 입출력이 없고, 시드가 같으면 같은 변경 열을 만든다."""

import random
from collections.abc import Iterator

from tidelake_loadgen.products.model import Change, Kind, Mix, Product

CATEGORIES = ("books", "fashion", "electronics", "grocery", "beauty", "sports")
STATUSES = ("ON_SALE", "SOLD_OUT", "HIDDEN")
PRICE_UNIT = 100
MAX_PRICE_UNITS = 5_000


def _new(prefix: str, number: int, rng: random.Random) -> Product:
    return Product(
        product_id=f"{prefix}-{number:06d}",
        name=f"상품 {number}",
        category=rng.choice(CATEGORIES),
        price=rng.randint(1, MAX_PRICE_UNITS) * PRICE_UNIT,
        status="ON_SALE",
    )


def _changed(product: Product, rng: random.Random) -> Product:
    """가격이나 상태를 바꾼 행. 앞의 값과 반드시 다르다."""
    if rng.random() < 0.5:
        others = [status for status in STATUSES if status != product.status]
        return Product(
            product.product_id, product.name, product.category, product.price, rng.choice(others)
        )
    step = rng.randint(1, 50) * PRICE_UNIT
    price = product.price + step if product.price <= step else product.price - step
    return Product(product.product_id, product.name, product.category, price, product.status)


def changes(count: int, seed: int, mix: Mix, prefix: str) -> Iterator[Change]:
    """변경 count건을 적용할 순서대로 만든다.

    이 실행이 넣은 상품만 고치고 지운다. 그래서 다른 행이 있는 테이블에도 적용할 수 있다.
    고치거나 지울 상품이 없을 때 그 종류가 뽑히면 대신 넣는다.
    """
    weights = (mix.insert, mix.update, mix.delete)
    if min(weights) < 0 or sum(weights) <= 0:
        raise ValueError(f"비율은 0 이상이고 하나는 0보다 커야 한다(받은 값: {weights})")
    rng = random.Random(seed)  # noqa: S311  # 재현할 수 있는 부하를 만드는 난수다. 보안 용도가 아니다
    kinds: tuple[Kind, ...] = ("insert", "update", "delete")
    live: list[Product] = []
    created = 0
    for _ in range(count):
        kind = rng.choices(kinds, weights)[0]
        if kind == "insert" or not live:
            created += 1
            product = _new(prefix, created, rng)
            live.append(product)
            yield Change("insert", product)
            continue
        index = rng.randrange(len(live))
        if kind == "update":
            live[index] = _changed(live[index], rng)
            yield Change("update", live[index])
        else:
            # 순서는 의미가 없으므로 끝의 것을 그 자리로 옮겨 한 번에 뺀다.
            live[index], live[-1] = live[-1], live[index]
            yield Change("delete", live.pop())
