"""CDC 토픽에 넣는 결함 레코드의 생성과 명령(CDCOPS-R3)을 검증한다.

Kafka와 레지스트리는 가짜 전송기로 대신한다.
직렬화는 고정한 계약의 스키마로 실제 Avro 바이트를 만든다.
"""

import io
import json
import os
import subprocess
import tomllib
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

import fastavro
import pytest

from tidelake_loadgen.commerce.contract import CHANGE_TOPICS
from tidelake_loadgen.commerce.faults import (
    INVALID_TIMESTAMP,
    MISSING_POSITION,
    REASONS,
    UNDECODABLE,
    UNKNOWN_OP,
    ChangeRecord,
    Fault,
    Sent,
    SubjectNotRegisteredError,
    main,
    payload,
    plan,
)

ROOT = Path(__file__).resolve().parents[2]
ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:9094",
    "KAFKA_CA_FILE": "/kafka-ca.crt",
    "KAFKA_USER": "loadgen",
    "KAFKA_PASSWORD": "secret",
    "CDC_FAULT_KAFKA_USER": "cdc-fault",
    "CDC_FAULT_KAFKA_PASSWORD": "fault-secret",
    "SCHEMA_REGISTRY_URL": "https://localhost:8081",
    "SCHEMA_REGISTRY_CA_FILE": "/registry-ca.crt",
    "SCHEMA_REGISTRY_USER": "loadgen",
    "SCHEMA_REGISTRY_PASSWORD": "secret",
}
# 레지스트리가 주제마다 돌려주는 최신 스키마 번호의 대역.
SCHEMA_IDS = {topic: number for number, topic in enumerate(CHANGE_TOPICS.values(), start=11)}
VALID_OPS = {"c", "u", "d", "r"}


def contract_schema(topic: str) -> Any:
    """고정한 contracts 커밋에서 토픽의 스키마를 읽는다."""
    commit = tomllib.loads((ROOT / "contracts.lock").read_text(encoding="utf-8"))["commit"]
    contracts = os.environ.get("CONTRACTS_DIR", str(ROOT.parent / "contracts"))

    def show(path: str) -> str:
        return subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
            ["git", "-C", contracts, "show", f"{commit}:{path}"],  # noqa: S607
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    path = tomllib.loads(show("topics.toml"))["topics"][topic]["schema"]
    return fastavro.parse_schema(json.loads(show(path)))


SCHEMAS = {topic: contract_schema(topic) for topic in CHANGE_TOPICS.values()}


def serialize(topic: str, record: ChangeRecord) -> bytes:
    """Confluent 형식(0x00, 스키마 번호 4바이트, Avro 본문)으로 계약의 스키마에 맞춰 쓴다."""
    body = io.BytesIO()
    fastavro.schemaless_writer(body, SCHEMAS[topic], dict(record))
    return b"\x00" + SCHEMA_IDS[topic].to_bytes(4, "big") + body.getvalue()


class FakeSink:
    def __init__(self, missing: str | None = None, failed: int = 0) -> None:
        self.missing = missing
        self.failed = failed
        self.prepared: list[str] = []
        self.sent: list[tuple[str, str, bytes]] = []
        self.settings: Any = None

    def prepare(self, topics: list[str]) -> None:
        if self.missing in topics:
            raise SubjectNotRegisteredError(f"{self.missing}-value")
        self.prepared = list(topics)

    def serialize(self, topic: str, record: ChangeRecord) -> bytes:
        return serialize(topic, record)

    def send(self, topic: str, key: str, value: bytes) -> None:
        self.sent.append((topic, key, value))

    def finish(self) -> Sent:
        return Sent(acked=len(self.sent) - self.failed, failed=self.failed)


def run(argv: list[str], sink: FakeSink) -> int:
    def make_sink(settings: Any) -> FakeSink:
        sink.settings = settings
        return sink

    return main(argv, ENV, make_sink)


def is_iso(text: str) -> bool:
    try:
        datetime.fromisoformat(text)
    except ValueError:
        return False
    return True


def decodes(topic: str, value: bytes) -> bool:
    """소비자가 읽을 수 있는 값인지. 형식 표시, 등록된 스키마 번호, 끝까지 읽히는 본문."""
    if value[:1] != b"\x00" or int.from_bytes(value[1:5], "big") != SCHEMA_IDS[topic]:
        return False
    body = io.BytesIO(value[5:])
    try:
        fastavro.schemaless_reader(body, SCHEMAS[topic], None)
    except EOFError:
        return False
    return body.read() == b""


def by_reason(faults: tuple[Fault, ...], reason: str) -> list[Fault]:
    return [fault for fault in faults if fault.reason == reason]


def test_cdcops_r3_same_seed_and_count_make_the_same_bytes_and_file(tmp_path: Path) -> None:
    """[CDCOPS-R3] 시드와 건수가 같으면 보낸 메시지(토픽, 키, 값의 바이트)와 기대 파일이 같다."""
    first, second = FakeSink(), FakeSink()
    first_file, second_file = tmp_path / "first.json", tmp_path / "second.json"

    run(["--count", "20", "--seed", "7", "--expect-file", str(first_file)], first)
    run(["--count", "20", "--seed", "7", "--expect-file", str(second_file)], second)

    assert first.sent == second.sent
    assert len(first.sent) == 20
    assert first_file.read_bytes() == second_file.read_bytes()


def test_cdcops_r3_another_seed_makes_other_records() -> None:
    """[CDCOPS-R3] 시드가 다르면 키와 값이 다르다."""
    seven, eight = FakeSink(), FakeSink()

    run(["--count", "20", "--seed", "7"], seven)
    run(["--count", "20", "--seed", "8"], eight)

    assert {key for _, key, _ in seven.sent}.isdisjoint({key for _, key, _ in eight.sent})
    assert [value for *_, value in seven.sent] != [value for *_, value in eight.sent]


def test_cdcops_r3_keys_are_fault_seed_number() -> None:
    """[CDCOPS-R3] 메시지 키는 `fault-<시드>-<번호>`다.

    압축 토픽이 키 없는 메시지를 거부하기 때문이다.
    """
    faults = plan(20, seed=7)

    assert [fault.key for fault in faults] == [f"fault-7-{number}" for number in range(1, 21)]


def test_cdcops_r3_reasons_are_spread_evenly_over_the_three_topics() -> None:
    """[CDCOPS-R3] 사유 넷이 고르게 돌아가고, 12건 이상이면 토픽마다 모든 사유가 들어간다."""
    faults = plan(24, seed=3)

    assert Counter(fault.reason for fault in faults) == dict.fromkeys(REASONS, 6)
    assert {(fault.topic, fault.reason) for fault in faults} == {
        (topic, reason) for topic in CHANGE_TOPICS.values() for reason in REASONS
    }


def test_cdcops_r3_expect_file_counts_faults_per_reason(tmp_path: Path) -> None:
    """[CDCOPS-R3] 기대 파일에는 보낸 건수, 키 접두사, 사유별 격리 건수가 있다."""
    sink = FakeSink()
    expect_file = tmp_path / "expected.json"

    code = run(["--count", "22", "--seed", "7", "--expect-file", str(expect_file)], sink)

    assert code == 0
    assert json.loads(expect_file.read_text(encoding="utf-8")) == {
        "key_prefix": "fault-7-",
        "quarantined": {
            INVALID_TIMESTAMP: 5,
            MISSING_POSITION: 5,
            UNDECODABLE: 6,
            UNKNOWN_OP: 6,
        },
        "sent": 22,
    }


def test_cdcops_r3_no_fault_record_can_be_decoded_or_passes_the_rules() -> None:
    """[CDCOPS-R3] 해독 불가는 읽히지 않고, 규칙 위반은 계약의 스키마로 끝까지 읽힌다."""
    faults = plan(36, seed=5)

    for fault in by_reason(faults, UNDECODABLE):
        assert not decodes(fault.topic, payload(fault, serialize)), fault.key
    for fault in faults:
        if fault.reason != UNDECODABLE:
            assert decodes(fault.topic, payload(fault, serialize)), fault.key


def test_cdcops_r3_undecodable_covers_missing_magic_unknown_schema_and_truncation() -> None:
    """[CDCOPS-R3] 해독 불가는 형식 표시 없음, 등록되지 않은 스키마 번호, 잘린 값을 모두 만든다."""
    values = [
        (fault.topic, payload(fault, serialize)) for fault in by_reason(plan(12, 1), UNDECODABLE)
    ]

    assert values[0][1][:1] != b"\x00"
    assert values[1][1][:1] == b"\x00"
    assert int.from_bytes(values[1][1][1:5], "big") not in SCHEMA_IDS.values()
    topic, cut = values[2]
    assert cut[:5] == b"\x00" + SCHEMA_IDS[topic].to_bytes(4, "big")
    assert len(cut) > 5


def test_cdcops_r3_each_rule_violation_breaks_only_its_own_rule() -> None:
    """[CDCOPS-R3] 규칙 위반 레코드는 사유의 규칙 하나만 어긴다(CDCOPS-R2의 먼저 걸리는 하나)."""
    faults = plan(48, seed=9)

    for fault in by_reason(faults, UNKNOWN_OP):
        assert fault.record is not None
        assert fault.record["op"] not in VALID_OPS
        assert fault.record["source_lsn"] is not None
        assert is_iso(fault.record["updated_at"])
    for fault in by_reason(faults, MISSING_POSITION):
        assert fault.record is not None
        assert fault.record["op"] in VALID_OPS
        assert fault.record["source_lsn"] is None
        assert is_iso(fault.record["updated_at"])
    for fault in by_reason(faults, INVALID_TIMESTAMP):
        assert fault.record is not None
        assert fault.record["op"] in VALID_OPS
        assert fault.record["source_lsn"] is not None
        assert not is_iso(fault.record["updated_at"])
    assert None in {fault.record["op"] for fault in by_reason(faults, UNKNOWN_OP) if fault.record}


def test_cdcops_r3_record_key_field_is_the_message_key() -> None:
    """[CDCOPS-R3] 규칙 위반 레코드의 기본 키는 메시지 키와 같다. 원천의 키와 겹치지 않는다."""
    for fault in plan(12, seed=2):
        if fault.record is not None:
            assert next(iter(fault.record.values())) == fault.key


def test_cdcops_r3_command_sends_with_the_cdc_fault_account(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[CDCOPS-R3] 명령은 결함 주입 계정(`cdc-fault`)으로 붙고, 세 토픽의 스키마를 먼저 확인한다."""
    sink = FakeSink()

    code = run(["--count", "8", "--seed", "4"], sink)

    assert code == 0
    assert sink.settings.kafka_user == "cdc-fault"
    assert sink.settings.kafka_password == ENV["CDC_FAULT_KAFKA_PASSWORD"]
    assert sink.settings.registry_user == "loadgen"
    assert sorted(sink.prepared) == sorted(CHANGE_TOPICS.values())
    assert capsys.readouterr().out.strip() == "acked=8 failed=0"


def test_cdcops_r3_command_sends_nothing_when_a_schema_is_not_registered(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[CDCOPS-R3] 주제에 등록된 스키마가 없으면 하나도 보내지 않고 실패한다(등록하지 않는다)."""
    sink = FakeSink(missing="commerce.cdc.orders.v1")

    code = run(["--count", "8"], sink)

    assert code == 1
    assert sink.sent == []
    assert capsys.readouterr().out.strip() == "acked=0 failed=0"


def test_cdcops_r3_command_fails_when_a_delivery_failed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[CDCOPS-R3] 전달에 실패한 메시지가 있으면 종료 코드가 1이다."""
    sink = FakeSink(failed=1)

    code = run(["--count", "4"], sink)

    assert code == 1
    assert capsys.readouterr().out.strip() == "acked=3 failed=1"


def test_cdcops_r3_command_refuses_a_negative_count(tmp_path: Path) -> None:
    """[CDCOPS-R3] 건수가 음수면 파일도 메시지도 만들지 않는다. 0건이면 빈 기대 파일을 남긴다."""
    refused, empty = FakeSink(), FakeSink()
    expect_file = tmp_path / "expected.json"

    assert run(["--count", "-1", "--expect-file", str(expect_file)], refused) == 1
    assert not expect_file.exists()
    assert refused.sent == []

    assert run(["--count", "0", "--expect-file", str(expect_file)], empty) == 0
    assert json.loads(expect_file.read_text(encoding="utf-8"))["quarantined"] == dict.fromkeys(
        REASONS, 0
    )
