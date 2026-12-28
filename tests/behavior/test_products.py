"""상품 목록에서 고른 이벤트와 silver 이벤트 파일(ENRICHOPS-R6)의 검증.

Kafka 대신 가짜 전송기를 쓴다.
"""

import json
from pathlib import Path

import pytest

from tidelake_loadgen.__main__ import main
from tidelake_loadgen.behavior import (
    HOT_PRODUCT,
    FaultRates,
    Plan,
    SendReport,
    UserBehaviorEvent,
    expect,
    generate,
    inject,
)

BASE = 1_797_292_800_000
PRODUCTS = ("run-1-p-000001", "run-1-p-000002", "run-1-p-000003")
ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:9094",
    "KAFKA_CA_FILE": "/tmp/kafka-ca.crt",  # noqa: S108  # 열지 않는 경로 값이다
    "KAFKA_USER": "loadgen",
    "KAFKA_PASSWORD": "k",
    "SCHEMA_REGISTRY_URL": "https://localhost:8081",
    "SCHEMA_REGISTRY_CA_FILE": "/tmp/local-ca.crt",  # noqa: S108
    "SCHEMA_REGISTRY_USER": "loadgen",
    "SCHEMA_REGISTRY_PASSWORD": "r",
}


class RecordingSender:
    """보낸 이벤트와 원시 값을 기억하고 모두 전달된 것으로 센다."""

    def __init__(self) -> None:
        self.sent: list[UserBehaviorEvent] = []
        self.raw: list[bytes] = []

    def prepare(self) -> None:
        return None

    def send(self, key: str, event: UserBehaviorEvent) -> None:
        self.sent.append(event)

    def send_raw(self, key: str, value: bytes) -> None:
        self.raw.append(value)

    def finish(self) -> SendReport:
        return SendReport(acked=len(self.sent) + len(self.raw), failed=0)


def run(argv: list[str], sender: RecordingSender) -> int:
    return main(argv, ENV, lambda: BASE, lambda _settings: sender)


def write_products(path: Path, lines: str) -> Path:
    path.write_text(lines, encoding="utf-8")
    return path


def test_enrichops_r6_events_pick_products_only_from_the_given_list() -> None:
    """[ENRICHOPS-R6] 상품 목록을 주면 모든 이벤트의 product_id가 목록 안이다.

    목록의 상품은 모두 한 번 이상 쓰인다.
    """
    found = list(generate(Plan(seed=4, count=600, base_time_ms=BASE, product_ids=PRODUCTS)))

    assert {event["product_id"] for event in found} == set(PRODUCTS)


def test_enrichops_r6_same_seed_and_list_give_the_same_events() -> None:
    """[ENRICHOPS-R6] 같은 시드와 목록은 같은 이벤트를 만든다. 목록이 다르면 상품만 다르다."""
    first = list(generate(Plan(seed=4, count=300, base_time_ms=BASE, product_ids=PRODUCTS)))
    again = list(generate(Plan(seed=4, count=300, base_time_ms=BASE, product_ids=PRODUCTS)))
    renamed = tuple(product.replace("run-1", "run-2") for product in PRODUCTS)
    other = list(generate(Plan(seed=4, count=300, base_time_ms=BASE, product_ids=renamed)))

    assert first == again
    assert [{**event, "product_id": None} for event in first] == [
        {**event, "product_id": None} for event in other
    ]
    assert first != other


def test_enrichops_r6_skewed_events_go_to_the_hot_product_outside_the_list() -> None:
    """[ENRICHOPS-R6] 쏠림을 켜면 목록 밖의 상품은 쏠림 상품 하나뿐이다."""
    events = list(generate(Plan(seed=5, count=1_000, base_time_ms=BASE, product_ids=PRODUCTS)))

    messages = inject(events, FaultRates(skew=0.5, late=0.05), 5, BASE)

    products = {m.event["product_id"] for m in messages if m.event is not None}
    assert products == {*PRODUCTS, HOT_PRODUCT}


def test_enrichops_r6_command_writes_the_events_expected_in_silver(tmp_path: Path) -> None:
    """[ENRICHOPS-R6] `--events-file`에는 silver에 있어야 할 이벤트만 JSON 한 줄씩 쓰인다.

    중복으로 다시 보낸 것, 격리될 것, 해독 불가는 빠지고, 쏠림·늦은 이벤트는 바뀐 값 그대로
    들어간다.
    """
    products = write_products(tmp_path / "products.txt", "\n".join(PRODUCTS) + "\n\n")
    events_file = tmp_path / "events.jsonl"
    expect_file = tmp_path / "expected.json"
    sender = RecordingSender()
    args = [
        "--count", "1000", "--seed", "8", "--products-file", str(products),
        "--events-file", str(events_file), "--expect-file", str(expect_file),
        "--duplicate-rate", "0.05", "--violation-rate", "0.02", "--undecodable-rate", "0.001",
        "--skew-rate", "0.5", "--late-rate", "0.05",
    ]  # fmt: skip

    code = run(args, sender)

    written = [json.loads(line) for line in events_file.read_text(encoding="utf-8").splitlines()]
    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert code == 0
    assert sorted(event["event_id"] for event in written) == expected["silver_event_ids"]
    assert len(written) == len({event["event_id"] for event in written})
    assert {event["product_id"] for event in written} == {*PRODUCTS, HOT_PRODUCT}
    sent_by_id = {event["event_id"]: event for event in sender.sent}
    assert all(sent_by_id[event["event_id"]] == event for event in written)
    assert sum(1 for event in written if event["occurred_at"] < BASE) == 50


def test_enrichops_r6_events_file_matches_the_expected_silver_without_faults(
    tmp_path: Path,
) -> None:
    """[ENRICHOPS-R6] 결함이 없으면 보낸 이벤트 전부가 보낸 순서대로 파일에 있다."""
    events_file = tmp_path / "events.jsonl"
    sender = RecordingSender()

    code = run(["--count", "50", "--seed", "2", "--events-file", str(events_file)], sender)

    written = [json.loads(line) for line in events_file.read_text(encoding="utf-8").splitlines()]
    assert code == 0
    assert written == sender.sent
    silver = expect(
        inject(list(generate(Plan(seed=2, count=50, base_time_ms=BASE))), FaultRates(), 2, BASE)
    )
    assert [event["event_id"] for event in written] != []
    assert sorted(event["event_id"] for event in written) == list(silver.silver_event_ids)


@pytest.mark.parametrize("content", ["", "\n  \n"])
def test_enrichops_r6_command_refuses_an_empty_product_list(
    tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """[ENRICHOPS-R6] 상품 목록이 비어 있으면 보내지 않고 실패한다."""
    products = write_products(tmp_path / "products.txt", content)
    sender = RecordingSender()

    code = run(["--count", "10", "--products-file", str(products)], sender)

    assert code == 1
    assert sender.sent == []
    assert capsys.readouterr().out == "acked=0 failed=0\n"
