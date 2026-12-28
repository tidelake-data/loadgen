"""원천 테이블 셋의 변경 생성과 적용(CDC-R9, R11)을 검증한다.

원천 DB는 메모리의 가짜 저장소로 대신한다.
"""

from collections import Counter

import pytest

from tidelake_loadgen.commerce import TABLES, Change, Mix, Row, Stamp, Table, apply_all, changes
from tidelake_loadgen.commerce.__main__ import main
from tidelake_loadgen.pacing import Timing

ENV = {
    "COMMERCE_DB_HOST": "localhost",
    "COMMERCE_DB_PORT": "5433",
    "COMMERCE_DB_NAME": "commerce",
    "COMMERCE_DB_USER": "loadgen",
    "COMMERCE_DB_PASSWORD": "secret",
    "COMMERCE_DB_CA_FILE": "/ca.crt",
}


class FakeStore:
    """기본 키 제약을 가진 테이블 셋을 흉내 낸다. 없는 행의 수정과 삭제는 오류다."""

    def __init__(self) -> None:
        self.rows: dict[Table, dict[str, Row]] = {table: {} for table in TABLES}
        self.applied: list[Change] = []

    def apply(self, change: Change) -> Stamp:
        """시각은 이력 테스트(test_history.py)가 본다. 여기서는 시각 없이 돌려준다."""
        self.applied.append(change)
        rows = self.rows[change.row.table]
        if change.kind == "insert":
            assert change.row.key not in rows
            rows[change.row.key] = change.row
        elif change.kind == "update":
            assert change.row.key in rows
            rows[change.row.key] = change.row
        else:
            del rows[change.row.key]
        return Stamp()


def kinds(found: list[Change], table: Table | None = None) -> Counter[str]:
    return Counter(change.kind for change in found if table in (None, change.row.table))


def test_cdc_r9_same_seed_makes_the_same_changes() -> None:
    """[CDC-R9] 같은 시드와 건수는 같은 변경 목록을 만든다. 시드가 다르면 다르다."""
    first = list(changes(300, seed=7, mix=Mix(), prefix="p"))
    second = list(changes(300, seed=7, mix=Mix(), prefix="p"))
    other = list(changes(300, seed=8, mix=Mix(), prefix="p"))

    assert first == second
    assert first != other


def test_cdc_r9_count_is_the_number_of_changes_per_table() -> None:
    """[CDC-R9] 건수는 테이블마다의 변경 수이고, 테이블 셋에 돌아가며 한 건씩 만든다."""
    found = list(changes(200, seed=1, mix=Mix(), prefix="p"))

    assert [change.row.table for change in found[:6]] == [*TABLES, *TABLES]
    assert Counter(change.row.table for change in found) == dict.fromkeys(TABLES, 200)


def test_cdc_r9_changes_can_be_applied_in_order_to_empty_tables() -> None:
    """[CDC-R9] 변경은 순서대로 적용된다. 있는 행만 고치고 지우며 같은 키를 두 번 넣지 않는다."""
    store = FakeStore()

    counts = apply_all(changes(2_000, seed=1, mix=Mix(), prefix="p"), store)

    for table in TABLES:
        found = kinds(store.applied, table)
        assert counts[table].total == 2_000
        assert (counts[table].inserted, counts[table].updated, counts[table].deleted) == (
            found["insert"],
            found["update"],
            found["delete"],
        )
        assert len(store.rows[table]) == counts[table].inserted - counts[table].deleted


def test_cdc_r9_mix_sets_the_share_of_each_kind() -> None:
    """[CDC-R9] 삽입·수정·삭제의 비율은 인자가 정한다."""
    found = kinds(
        list(changes(10_000, seed=3, mix=Mix(insert=0.2, update=0.7, delete=0.1), prefix="p")),
        "orders",
    )

    assert found["insert"] / 10_000 == pytest.approx(0.2, abs=0.03)
    assert found["update"] / 10_000 == pytest.approx(0.7, abs=0.03)
    assert found["delete"] / 10_000 == pytest.approx(0.1, abs=0.03)


def test_cdc_r9_first_change_is_an_insert_and_only_inserts_when_asked() -> None:
    """[CDC-R9] 고치거나 지울 행이 없으면 넣는다. 삽입만 요청하면 전부 삽입이다."""
    mostly_delete = list(
        changes(50, seed=1, mix=Mix(insert=0.0, update=0.0, delete=1.0), prefix="p")
    )
    only_insert = list(changes(50, seed=1, mix=Mix(insert=1.0, update=0.0, delete=0.0), prefix="p"))

    assert [change.kind for change in mostly_delete[:3]] == ["insert"] * 3
    assert kinds(mostly_delete, "orders") == {"insert": 25, "delete": 25}
    assert kinds(only_insert) == {"insert": 150}


def test_cdc_r11_last_product_and_customer_are_never_deleted() -> None:
    """[CDC-R11] 삭제만 요청해도 상품과 회원은 마지막 하나를 지우지 않고 대신 넣는다."""
    store = FakeStore()

    for change in changes(200, seed=2, mix=Mix(insert=0.0, update=0.0, delete=1.0), prefix="p"):
        store.apply(change)
        if change.row.table == "orders":
            assert store.rows["products"]
            assert store.rows["customers"]

    assert kinds(store.applied, "products")["update"] == 0
    assert kinds(store.applied, "products")["delete"] > 0


def test_cdc_r11_orders_point_to_a_customer_and_product_that_exist_then() -> None:
    """[CDC-R11] 주문을 넣는 변경마다 그 직전 상태에 그 주문의 회원과 상품이 있다."""
    store = FakeStore()
    inserted = 0

    for change in changes(3_000, seed=9, mix=Mix(insert=0.3, update=0.3, delete=0.4), prefix="p"):
        if change.row.table == "orders" and change.kind == "insert":
            inserted += 1
            assert change.row.get("customer_id") in store.rows["customers"]
            product = store.rows["products"][str(change.row.get("product_id"))]
            assert change.row.number("amount") == product.number("price") * change.row.number(
                "quantity"
            )
        store.apply(change)

    assert inserted > 500


def test_cdc_r9_updates_change_the_row_and_keep_its_key() -> None:
    """[CDC-R9] 수정은 그 행의 값 하나를 바꾸고, 같은 행이 여러 번 수정된다.

    주문이 가리키는 대상은 그대로다.
    """
    found = list(changes(300, seed=5, mix=Mix(insert=0.1, update=0.9, delete=0.0), prefix="p"))
    latest: dict[str, Row] = {}
    repeated = 0
    for change in found:
        before = latest.get(change.row.key)
        if change.kind == "update":
            assert before is not None
            differing = [
                name
                for (name, old), (_, new) in zip(before.values, change.row.values, strict=True)
                if old != new
            ]
            assert len(differing) == 1
            assert differing[0] in {"price", "status", "grade", "category"}
            repeated += 1
        latest[change.row.key] = change.row

    assert repeated > len(latest)


def test_enrichops_r8_product_updates_also_change_the_category() -> None:
    """[ENRICHOPS-R8] 상품 수정은 status, 가격과 함께 category도 바꾼다.

    결합 결과가 시점에 따라 달라지는지 e2e가 검증할 수 있게 한다. 바뀐 category는 정해진 값 안이다.
    """
    found = list(changes(600, seed=11, mix=Mix(insert=0.2, update=0.8, delete=0.0), prefix="p"))
    latest: dict[str, Row] = {}
    changed: Counter[str] = Counter()
    for change in found:
        before = latest.get(change.row.key)
        if change.kind == "update" and change.row.table == "products" and before is not None:
            for (name, old), (_, new) in zip(before.values, change.row.values, strict=True):
                if old != new:
                    changed[name] += 1
        latest[change.row.key] = change.row

    assert set(changed) == {"category", "price", "status"}
    assert min(changed.values()) > 50
    categories = {row.get("category") for row in latest.values() if row.table == "products"}
    assert categories <= {"books", "fashion", "electronics", "grocery", "beauty", "sports"}


def test_cdc_r9_keys_carry_the_prefix_and_values_fit_the_contract() -> None:
    """[CDC-R9] 키는 접두사와 테이블 표시로 시작하고, 값은 계약의 컬럼과 정해진 값이다."""
    found = list(changes(200, seed=2, mix=Mix(), prefix="run-a"))
    marks = {"products": "run-a-p-", "customers": "run-a-c-", "orders": "run-a-o-"}
    columns = {
        "products": ("name", "category", "price", "status"),
        "customers": ("grade", "region", "status"),
        "orders": ("customer_id", "product_id", "quantity", "amount", "status"),
    }

    for change in found:
        row = change.row
        assert row.key.startswith(marks[row.table])
        assert tuple(name for name, _ in row.values) == columns[row.table]
    products = [change.row for change in found if change.row.table == "products"]
    orders = [change.row for change in found if change.row.table == "orders"]
    assert all(row.number("price") > 0 for row in products)
    assert {row.get("status") for row in products} <= {"ON_SALE", "SOLD_OUT", "HIDDEN"}
    assert all(1 <= row.number("quantity") <= 5 for row in orders)
    assert {row.get("status") for row in orders} <= {"CREATED", "PAID", "SHIPPED", "CANCELLED"}


def test_cdc_r9_row_refuses_an_unknown_column_and_a_text_column_as_number() -> None:
    """[CDC-R9] 행에 없는 컬럼을 읽거나 바꾸면 오류이고, 문자 컬럼을 정수로 읽으면 오류다."""
    row = Row("customers", "c-1", (("grade", "BASIC"),))

    assert row.replaced("grade", "GOLD").get("grade") == "GOLD"
    with pytest.raises(KeyError):
        row.get("price")
    with pytest.raises(KeyError):
        row.replaced("price", 1)
    with pytest.raises(TypeError, match="정수"):
        row.number("grade")


@pytest.mark.parametrize("mix", [Mix(insert=0.0, update=0.0, delete=0.0), Mix(insert=-0.1)])
def test_cdc_r9_invalid_mix_is_refused(mix: Mix) -> None:
    """[CDC-R9] 비율이 음수이거나 모두 0이면 만들지 않는다."""
    with pytest.raises(ValueError, match="비율"):
        list(changes(10, seed=1, mix=mix, prefix="p"))


def report_lines(found: list[Change]) -> list[str]:
    return [
        f"{table} inserted={kinds(found, table)['insert']} "
        f"updated={kinds(found, table)['update']} deleted={kinds(found, table)['delete']}"
        for table in TABLES
    ]


def test_cdc_r9_command_applies_changes_and_prints_counts_per_table(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[CDC-R9] 명령은 변경을 적용하고 테이블마다 종류별 건수를 한 줄씩 출력한다."""
    store = FakeStore()
    opened = []

    def open_store(settings: object) -> FakeStore:
        opened.append(settings)
        return store

    code = main(["--count", "100", "--seed", "4", "--id-prefix", "run-b"], ENV, open_store)

    assert code == 0
    assert capsys.readouterr().out.splitlines() == report_lines(store.applied)
    assert len(store.applied) == 300
    assert len(opened) == 1


def test_cdc_r9_command_reads_the_mix(capsys: pytest.CaptureFixture[str]) -> None:
    """[CDC-R9] 명령의 비율 인자가 생성에 전달된다."""
    store = FakeStore()

    code = main(
        ["--count", "30", "--insert-rate", "1", "--update-rate", "0", "--delete-rate", "0"],
        ENV,
        lambda _: store,
    )

    assert code == 0
    assert capsys.readouterr().out.splitlines() == [
        f"{table} inserted=30 updated=0 deleted=0" for table in TABLES
    ]


def test_cdc_r9_command_refuses_an_invalid_mix(capsys: pytest.CaptureFixture[str]) -> None:
    """[CDC-R9] 비율이 틀리면 DB에 붙지 않고 끝낸다."""
    opened = []

    code = main(
        ["--count", "5", "--insert-rate", "0", "--update-rate", "0", "--delete-rate", "0"],
        ENV,
        lambda settings: opened.append(settings),  # type: ignore[arg-type,return-value]  # 불리지 않는다
    )

    assert code == 1
    assert opened == []
    assert capsys.readouterr().out.splitlines() == [
        f"{table} inserted=0 updated=0 deleted=0" for table in TABLES
    ]


class FakeTime:
    """시계와 기다림의 대역. 기다린 만큼만 시각이 간다."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    @property
    def timing(self) -> Timing:
        return Timing(clock=self.clock, sleep=self.sleep)


def test_cdcops_r11_command_paces_changes_without_changing_them() -> None:
    """[CDCOPS-R11] `--rate`를 주면 적용하는 변경 열은 같고, 변경 수 / 초당 변경 수 이상 걸린다.

    주지 않으면 기다리지 않는다. 검증이 "변경을 만드는 도중"이라는 조건을 만드는 데 쓴다.
    """
    arguments = ["--count", "20", "--seed", "3", "--id-prefix", "run-r"]
    unpaced, paced_store = FakeStore(), FakeStore()
    idle, fake = FakeTime(), FakeTime()

    main(arguments, ENV, lambda _: unpaced, idle.timing)
    code = main([*arguments, "--rate", "50"], ENV, lambda _: paced_store, fake.timing)

    assert code == 0
    assert paced_store.applied == unpaced.applied
    assert idle.sleeps == []
    assert fake.now - 1000.0 == pytest.approx(60 / 50)


@pytest.mark.parametrize("rate", ["0", "-5"])
def test_cdcops_r11_command_refuses_a_rate_that_is_not_positive(
    rate: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """[CDCOPS-R11] 0 이하의 속도는 DB에 붙지 않고 실패한다."""
    opened = []

    code = main(
        ["--count", "5", "--rate", rate],
        ENV,
        lambda settings: opened.append(settings),  # type: ignore[arg-type,return-value]  # 불리지 않는다
    )

    assert code == 1
    assert opened == []
    assert capsys.readouterr().out.splitlines() == [
        f"{table} inserted=0 updated=0 deleted=0" for table in TABLES
    ]
