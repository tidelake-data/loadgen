"""원천 변경의 이력 파일(ENRICHOPS-R5)을 검증한다.

원천 DB는 시각을 돌려주는 가짜 저장소로 대신한다.
"""

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from tidelake_loadgen.commerce import Change, Mix, Row, Stamp, apply_all, changes, entry, stamp
from tidelake_loadgen.commerce.__main__ import main
from tidelake_loadgen.history import HistoryEntry, HistoryFormatError, from_line, to_line

ENV = {
    "COMMERCE_DB_HOST": "localhost",
    "COMMERCE_DB_PORT": "5433",
    "COMMERCE_DB_NAME": "commerce",
    "COMMERCE_DB_USER": "loadgen",
    "COMMERCE_DB_PASSWORD": "secret",
    "COMMERCE_DB_CA_FILE": "/ca.crt",
}
START_US = 1_797_292_800_000_000


class StampingStore:
    """변경마다 1초씩 늘어나는 시각을 DB처럼 돌려준다. 삭제에는 시각이 없다.

    history가 주어지면 적용할 때마다 그때까지 파일에 쓰인 줄 수를 적는다.
    """

    def __init__(self, history: Path | None = None) -> None:
        self.ticks = 0
        self.history = history
        self.lines_seen: list[int] = []
        self.applied: list[Change] = []

    def apply(self, change: Change) -> Stamp:
        if self.history is not None:
            self.lines_seen.append(len(self.history.read_text(encoding="utf-8").splitlines()))
        self.applied.append(change)
        self.ticks += 1
        if change.kind == "delete":
            return Stamp()
        now = START_US + self.ticks * 1_000_000
        if change.row.table != "orders":
            return Stamp(updated_at=now)
        return Stamp(updated_at=now, ordered_at=START_US)


def test_enrichops_r5_entry_keeps_the_kind_key_values_and_db_times() -> None:
    """[ENRICHOPS-R5] 이력 한 줄은 변경의 종류, 키, 값과 저장소가 돌려준 시각을 그대로 가진다."""
    row = Row("orders", "o-1", (("product_id", "p-1"), ("amount", 3000), ("status", "CREATED")))

    found = entry(Change("insert", row), Stamp(updated_at=START_US + 7, ordered_at=START_US + 5))

    assert found == HistoryEntry(
        table="orders",
        kind="insert",
        key="o-1",
        values=(("product_id", "p-1"), ("amount", 3000), ("status", "CREATED")),
        updated_at=START_US + 7,
        ordered_at=START_US + 5,
    )


def test_enrichops_r5_line_is_json_with_fixed_fields_and_round_trips() -> None:
    """[ENRICHOPS-R5] 줄은 JSON 하나이고 필드가 정해져 있다. 읽으면 같은 이력이 된다."""
    written = HistoryEntry(
        table="products",
        kind="update",
        key="p-1",
        values=(("name", "상품 1"), ("category", "books"), ("price", 1000)),
        updated_at=START_US,
        ordered_at=None,
    )

    line = to_line(written)

    assert "\n" not in line
    assert json.loads(line) == {
        "table": "products",
        "kind": "update",
        "key": "p-1",
        "values": {"name": "상품 1", "category": "books", "price": 1000},
        "updated_at": START_US,
        "ordered_at": None,
    }
    assert from_line(line) == written


@pytest.mark.parametrize(
    "line",
    [
        "not json",
        "[]",
        '{"table": "products", "kind": "insert", "key": "p-1", "values": {}}',
        '{"table": "products", "kind": "upsert", "key": "p-1", "values": {},'
        ' "updated_at": 1, "ordered_at": null}',
        '{"table": "products", "kind": "insert", "key": "p-1", "values": {"price": 1.5},'
        ' "updated_at": 1, "ordered_at": null}',
        '{"table": "products", "kind": "insert", "key": "p-1", "values": {},'
        ' "updated_at": "10:00", "ordered_at": null}',
        '{"table": "products", "kind": "insert", "key": "p-1", "values": [],'
        ' "updated_at": 1, "ordered_at": null}',
        '{"table": "products", "kind": "insert", "key": 1, "values": {},'
        ' "updated_at": 1, "ordered_at": null}',
    ],
)
def test_enrichops_r5_reading_a_broken_line_fails_with_a_clear_error(line: str) -> None:
    """[ENRICHOPS-R5] 형식이 틀린 줄은 읽지 않고 실패한다.

    JSON이 아닌 줄, 필드 누락, 모르는 종류, 틀린 타입을 본다.
    """
    with pytest.raises(HistoryFormatError):
        from_line(line)


def test_enrichops_r5_db_times_become_microseconds_since_epoch() -> None:
    """[ENRICHOPS-R5] DB가 돌려준 시각은 UTC 기준 마이크로초 정수가 된다.

    시간대가 달라도 같은 순간이면 같은 값이다.
    """
    at = datetime(2026, 12, 15, 0, 0, 0, 123_456, tzinfo=UTC)
    seoul = at.astimezone(timezone(timedelta(hours=9)))

    found = stamp(("ordered_at", "updated_at"), (at, seoul + timedelta(microseconds=1)))

    assert found == Stamp(ordered_at=START_US + 123_456, updated_at=START_US + 123_457)


def test_enrichops_r5_times_without_a_time_zone_are_refused() -> None:
    """[ENRICHOPS-R5] 시간대 없는 시각은 기준을 알 수 없어 받지 않는다."""
    with pytest.raises(ValueError, match="시간대"):
        stamp(("updated_at",), (datetime(2026, 12, 15),))  # 시간대 없는 값을 일부러 만든다


def test_enrichops_r5_apply_all_records_every_change_in_order_with_its_times() -> None:
    """[ENRICHOPS-R5] 적용한 변경마다 한 줄씩 적용 순서대로 남는다. 삭제 줄에는 시각이 없다."""
    store = StampingStore()
    recorded: list[HistoryEntry] = []

    apply_all(changes(200, seed=3, mix=Mix(), prefix="h"), store, recorded.append)

    assert [(item.kind, item.key) for item in recorded] == [
        (change.kind, change.row.key) for change in store.applied
    ]
    for number, item in enumerate(recorded, start=1):
        if item.kind == "delete":
            assert (item.updated_at, item.ordered_at) == (None, None)
        else:
            assert item.updated_at == START_US + number * 1_000_000
            assert item.ordered_at == (START_US if item.table == "orders" else None)
    assert {item.kind for item in recorded} == {"insert", "update", "delete"}


def test_enrichops_r5_command_writes_one_line_per_change_as_it_goes(tmp_path: Path) -> None:
    """[ENRICHOPS-R5] `--history-file`에는 변경을 적용할 때마다 한 줄이 바로 쓰인다.

    e2e가 실행 도중에 그때까지의 상품을 읽는다. 앞 변경의 줄은 다음 변경을 적용하기 전에 파일에
    있다.
    """
    history = tmp_path / "history.jsonl"
    store = StampingStore(history)

    code = main(
        ["--count", "20", "--seed", "5", "--id-prefix", "run-h", "--history-file", str(history)],
        ENV,
        lambda _: store,
    )

    lines = history.read_text(encoding="utf-8").splitlines()
    assert code == 0
    assert len(lines) == 60
    assert store.lines_seen == list(range(60))
    entries = [from_line(line) for line in lines]
    assert [(item.table, item.kind, item.key) for item in entries] == [
        (change.row.table, change.kind, change.row.key) for change in store.applied
    ]
    assert entries[0].updated_at == START_US + 1_000_000


def test_enrichops_r5_command_without_history_file_writes_nothing(tmp_path: Path) -> None:
    """[ENRICHOPS-R5] 이력 파일을 주지 않으면 변경은 그대로 적용되고 파일을 만들지 않는다."""
    store = StampingStore()

    code = main(["--count", "5", "--id-prefix", "run-n"], ENV, lambda _: store)

    assert code == 0
    assert len(store.applied) == 15
    assert list(tmp_path.iterdir()) == []


def test_enrichops_r5_reading_a_column_that_is_not_in_the_line_fails() -> None:
    """[ENRICHOPS-R5] 이력 줄에 없는 컬럼을 읽으면 형식 오류다."""
    found = HistoryEntry("products", "insert", "p-1", (("price", 1),), START_US, None)

    with pytest.raises(HistoryFormatError, match="category"):
        found.get("category")
