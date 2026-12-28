"""기대 행 계산 명령(ENRICHOPS-R7)의 검증. 원천 DB와 Kafka 대신 가짜 저장소와 전송기를 쓴다."""

import json
import logging
from pathlib import Path

import pytest

from tidelake_loadgen.__main__ import main as send_main
from tidelake_loadgen.behavior import SendReport, UserBehaviorEvent
from tidelake_loadgen.commerce import Change, Stamp
from tidelake_loadgen.commerce.__main__ import main as commerce_main
from tidelake_loadgen.enrich.__main__ import main
from tidelake_loadgen.history import HistoryEntry, from_line, to_line

DB_ENV = {
    "COMMERCE_DB_HOST": "localhost",
    "COMMERCE_DB_PORT": "5433",
    "COMMERCE_DB_NAME": "commerce",
    "COMMERCE_DB_USER": "loadgen",
    "COMMERCE_DB_PASSWORD": "secret",
    "COMMERCE_DB_CA_FILE": "/ca.crt",
}
KAFKA_ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:9094",
    "KAFKA_CA_FILE": "/tmp/kafka-ca.crt",  # noqa: S108  # 열지 않는 경로 값이다
    "KAFKA_USER": "loadgen",
    "KAFKA_PASSWORD": "k",
    "SCHEMA_REGISTRY_URL": "https://localhost:8081",
    "SCHEMA_REGISTRY_CA_FILE": "/tmp/local-ca.crt",  # noqa: S108
    "SCHEMA_REGISTRY_USER": "loadgen",
    "SCHEMA_REGISTRY_PASSWORD": "r",
}
START_MS = 1_797_328_800_000
TABLE = "gold.category_activity_1m"


class ClockStore:
    """변경마다 20밀리초씩 가는 DB 시각을 돌려준다.

    주문의 ordered_at은 넣을 때의 시각으로 고정된다.
    """

    def __init__(self) -> None:
        self.ticks = 0
        self.ordered: dict[str, int] = {}

    def apply(self, change: Change) -> Stamp:
        self.ticks += 1
        if change.kind == "delete":
            return Stamp()
        now = (START_MS + self.ticks * 20) * 1_000 + 123
        if change.row.table != "orders":
            return Stamp(updated_at=now)
        ordered = self.ordered.setdefault(change.row.key, now)
        return Stamp(updated_at=now, ordered_at=ordered)


class SilentSender:
    def prepare(self) -> None:
        return None

    def send(self, key: str, event: UserBehaviorEvent) -> None:
        return None

    def send_raw(self, key: str, value: bytes) -> None:
        return None

    def finish(self) -> SendReport:
        return SendReport(acked=0, failed=0)


def history_of(path: Path) -> list[HistoryEntry]:
    return [from_line(line) for line in path.read_text(encoding="utf-8").splitlines()]


def run_sources(tmp_path: Path) -> tuple[Path, Path]:
    """원천 변경을 적용하고, 이력의 상품으로 이벤트를 만든다. e2e의 2~3단계를 대역으로 돌린다."""
    history = tmp_path / "history.jsonl"
    commerce_main(
        ["--count", "300", "--seed", "6", "--id-prefix", "run-e", "--history-file", str(history)],
        DB_ENV,
        lambda _: ClockStore(),
    )
    products = sorted({item.key for item in history_of(history) if item.table == "products"})
    products_file = tmp_path / "products.txt"
    products_file.write_text("\n".join(products), encoding="utf-8")
    events = tmp_path / "events.jsonl"
    send_main(
        [
            "--count",
            "2000",
            "--seed",
            "6",
            "--base-time-ms",
            str(START_MS),
            "--products-file",
            str(products_file),
            "--events-file",
            str(events),
            "--skew-rate",
            "0.5",
            "--late-rate",
            "0.05",
            "--duplicate-rate",
            "0.05",
            "--violation-rate",
            "0.02",
        ],
        KAFKA_ENV,
        lambda: START_MS,
        lambda _settings: SilentSender(),
    )
    return history, events


def files(events: Path | None, history: Path, expect_file: Path) -> list[str]:
    given = [] if events is None else ["--events-file", str(events)]
    return [*given, "--history-file", str(history), "--expect-file", str(expect_file)]


def test_enrichops_r7_command_writes_the_expected_rows_from_the_two_files(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """[ENRICHOPS-R7] 이벤트 파일과 이력 파일에서 기대 행을 계산해 `--expect-file`에 쓴다.

    이벤트 수의 합은 상품이 있는 silver 이벤트 수, 주문 수의 합은 마지막 상태가 살아 있는 주문 수다.
    category가 바뀐 상품이 있어 한 실행 안에 여러 category가 나온다.
    """
    history, events = run_sources(tmp_path)
    expect_file = tmp_path / "expected.json"

    code = main(files(events, history, expect_file))

    rows = json.loads(expect_file.read_text(encoding="utf-8"))[TABLE]
    silver = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    last: dict[str, HistoryEntry] = {}
    for item in history_of(history):
        if item.table == "orders":
            last[item.key] = item
    live = [o for o in last.values() if o.kind != "delete" and o.get("status") != "CANCELLED"]
    assert code == 0
    assert capsys.readouterr().out.endswith(f"rows={len(rows)}\n")
    assert sum(row["event_count"] for row in rows) == sum(1 for e in silver if e["product_id"])
    assert sum(row["order_count"] for row in rows) == len(live)
    assert sum(row["order_amount"] for row in rows) == sum(int(o.get("amount")) for o in live)
    assert len({row["category"] for row in rows} - {"UNKNOWN"}) >= 2
    assert "UNKNOWN" in {row["category"] for row in rows}
    assert all("emitted_at" not in row for row in rows)


def test_enrichops_r7_several_history_files_count_as_one_in_the_given_order(tmp_path: Path) -> None:
    """[ENRICHOPS-R7] `--history-file`을 여러 번 주면 준 순서대로 이어 붙인 이력과 같다."""
    history, events = run_sources(tmp_path)
    lines = history.read_text(encoding="utf-8").splitlines(keepends=True)
    head, tail = tmp_path / "head.jsonl", tmp_path / "tail.jsonl"
    head.write_text("".join(lines[:400]), encoding="utf-8")
    tail.write_text("".join(lines[400:]), encoding="utf-8")
    whole, split = tmp_path / "whole.json", tmp_path / "split.json"

    main(files(events, history, whole))
    main(["--history-file", str(head), *files(events, tail, split)])

    assert split.read_text(encoding="utf-8") == whole.read_text(encoding="utf-8")


def test_enrichops_r7_command_with_only_history_counts_orders(tmp_path: Path) -> None:
    """[ENRICHOPS-R7] 이벤트 파일 없이도 이력의 주문으로 기대 행을 만든다."""
    history = tmp_path / "history.jsonl"
    order = HistoryEntry(
        "orders",
        "insert",
        "o-1",
        (("product_id", "p-1"), ("amount", 4200), ("status", "PAID")),
        START_MS * 1_000,
        START_MS * 1_000,
    )
    history.write_text(to_line(order) + "\n", encoding="utf-8")
    expect_file = tmp_path / "expected.json"

    code = main(files(None, history, expect_file))

    rows = json.loads(expect_file.read_text(encoding="utf-8"))[TABLE]
    assert code == 0
    assert [(row["category"], row["order_count"], row["order_amount"]) for row in rows] == [
        ("UNKNOWN", 1, 4200)
    ]


@pytest.mark.parametrize(
    ("events_text", "history_text", "named"),
    [
        ('{"event_id": "e-1"}\n', "", "events.jsonl:1"),
        ("not json\n", "", "events.jsonl:1"),
        ('{"event_id": "e-1", "event_type": "JUMP", "occurred_at": 1, "user_id": "u",'
         ' "session_id": "s", "product_id": null, "quantity": null, "platform": "WEB"}\n',
         "", "events.jsonl:1"),
        ("", '\n{"table": "products"}\n', "history.jsonl:2"),
    ],
)  # fmt: skip
def test_enrichops_r7_command_refuses_a_broken_file_and_names_the_line(
    tmp_path: Path,
    events_text: str,
    history_text: str,
    named: str,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """[ENRICHOPS-R7] 형식이 틀린 줄이 있으면 기대 파일을 쓰지 않고 실패한다.

    오류에 파일과 줄 번호가 있다.
    """
    events, history = tmp_path / "events.jsonl", tmp_path / "history.jsonl"
    events.write_text(events_text, encoding="utf-8")
    history.write_text(history_text, encoding="utf-8")
    expect_file = tmp_path / "expected.json"

    with caplog.at_level(logging.ERROR):
        code = main(files(events, history, expect_file))

    assert code == 1
    assert not expect_file.exists()
    assert capsys.readouterr().out == "rows=0\n"
    assert named in caplog.text
