"""상품 변경의 생성과 적용(CDC-R9)을 검증한다. 원천 DB는 메모리의 가짜 저장소로 대신한다."""

from collections import Counter

import pytest

from tidelake_loadgen.products import Change, Mix, Product, apply_all, changes
from tidelake_loadgen.products.__main__ import main

ENV = {
    "COMMERCE_DB_HOST": "localhost",
    "COMMERCE_DB_PORT": "5433",
    "COMMERCE_DB_NAME": "commerce",
    "COMMERCE_DB_USER": "loadgen",
    "COMMERCE_DB_PASSWORD": "secret",
    "COMMERCE_DB_CA_FILE": "/ca.crt",
}


class FakeStore:
    """기본 키 제약을 가진 테이블 하나를 흉내 낸다. 없는 행의 수정과 삭제는 오류다."""

    def __init__(self) -> None:
        self.rows: dict[str, Product] = {}
        self.applied: list[Change] = []

    def insert(self, product: Product) -> None:
        assert product.product_id not in self.rows
        self.rows[product.product_id] = product

    def update(self, product: Product) -> None:
        assert product.product_id in self.rows
        self.rows[product.product_id] = product

    def delete(self, product_id: str) -> None:
        del self.rows[product_id]

    def apply(self, change: Change) -> None:
        self.applied.append(change)
        if change.kind == "insert":
            self.insert(change.product)
        elif change.kind == "update":
            self.update(change.product)
        else:
            self.delete(change.product.product_id)


def kinds(found: list[Change]) -> Counter[str]:
    return Counter(change.kind for change in found)


def test_cdc_r9_same_seed_makes_the_same_changes() -> None:
    """[CDC-R9] 같은 시드와 건수는 같은 변경 목록을 만든다. 시드가 다르면 다르다."""
    first = list(changes(500, seed=7, mix=Mix(), prefix="p"))
    second = list(changes(500, seed=7, mix=Mix(), prefix="p"))
    other = list(changes(500, seed=8, mix=Mix(), prefix="p"))

    assert first == second
    assert first != other
    assert len(first) == 500


def test_cdc_r9_changes_can_be_applied_in_order_to_an_empty_table() -> None:
    """[CDC-R9] 변경은 순서대로 적용된다. 있는 행만 고치고 지우며 같은 키를 두 번 넣지 않는다."""
    store = FakeStore()

    counts = apply_all(changes(2_000, seed=1, mix=Mix(), prefix="p"), store)

    assert counts.total == 2_000
    assert (counts.inserted, counts.updated, counts.deleted) == (
        kinds(store.applied)["insert"],
        kinds(store.applied)["update"],
        kinds(store.applied)["delete"],
    )
    assert len(store.rows) == counts.inserted - counts.deleted


def test_cdc_r9_mix_sets_the_share_of_each_kind() -> None:
    """[CDC-R9] 삽입·수정·삭제의 비율은 인자가 정한다."""
    found = kinds(
        list(changes(10_000, seed=3, mix=Mix(insert=0.2, update=0.7, delete=0.1), prefix="p"))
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

    assert mostly_delete[0].kind == "insert"
    assert kinds(mostly_delete) == {"insert": 25, "delete": 25}
    assert kinds(only_insert) == {"insert": 50}


def test_cdc_r9_updates_change_the_row_and_keep_its_key() -> None:
    """[CDC-R9] 수정은 그 상품의 가격이나 상태를 바꾸고, 같은 상품이 여러 번 수정된다."""
    found = list(changes(300, seed=5, mix=Mix(insert=0.1, update=0.9, delete=0.0), prefix="p"))
    latest: dict[str, Product] = {}
    repeated = 0
    for change in found:
        before = latest.get(change.product.product_id)
        if change.kind == "update":
            assert before is not None
            assert before != change.product
            assert (before.name, before.category) == (change.product.name, change.product.category)
            repeated += 1
        latest[change.product.product_id] = change.product

    assert repeated > len(latest)


def test_cdc_r9_product_ids_carry_the_prefix_and_values_fit_the_contract() -> None:
    """[CDC-R9] 상품 번호는 접두사로 시작하고, 가격은 양의 정수, 상태는 정해진 값이다."""
    found = list(changes(200, seed=2, mix=Mix(), prefix="run-a"))

    assert all(change.product.product_id.startswith("run-a-") for change in found)
    assert all(change.product.price > 0 for change in found)
    assert {change.product.status for change in found} <= {"ON_SALE", "SOLD_OUT", "HIDDEN"}


@pytest.mark.parametrize("mix", [Mix(insert=0.0, update=0.0, delete=0.0), Mix(insert=-0.1)])
def test_cdc_r9_invalid_mix_is_refused(mix: Mix) -> None:
    """[CDC-R9] 비율이 음수이거나 모두 0이면 만들지 않는다."""
    with pytest.raises(ValueError, match="비율"):
        list(changes(10, seed=1, mix=mix, prefix="p"))


def test_cdc_r9_command_applies_changes_and_prints_counts(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[CDC-R9] 명령은 변경을 적용하고 종류별 건수를 한 줄로 출력한다."""
    store = FakeStore()
    opened = []

    def open_store(settings: object) -> FakeStore:
        opened.append(settings)
        return store

    code = main(["--count", "100", "--seed", "4", "--id-prefix", "run-b"], ENV, open_store)

    out = capsys.readouterr().out.strip()
    found = kinds(store.applied)
    assert code == 0
    assert out == f"inserted={found['insert']} updated={found['update']} deleted={found['delete']}"
    assert sum(found.values()) == 100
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
    assert capsys.readouterr().out.strip() == "inserted=30 updated=0 deleted=0"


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
    assert capsys.readouterr().out.strip() == "inserted=0 updated=0 deleted=0"
