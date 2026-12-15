"""전송 흐름과 명령의 검증(INGEST-R8, R9, R10). Kafka 대신 가짜 전송기를 쓴다."""

from pathlib import Path

import pytest

from tidelake_loadgen.__main__ import main
from tidelake_loadgen.behavior import (
    Plan,
    SchemaNotRegisteredError,
    SendReport,
    UserBehaviorEvent,
    generate,
    send_all,
)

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


class FakeSender:
    """보낸 것을 기억하고, 지정한 키의 이벤트는 전달 실패로 센다."""

    def __init__(
        self, registered: bool = True, failing_users: frozenset[str] = frozenset()
    ) -> None:
        self.registered = registered
        self.failing_users = failing_users
        self.sent: list[tuple[str, UserBehaviorEvent]] = []

    def prepare(self) -> None:
        if not self.registered:
            raise SchemaNotRegisteredError("commerce.behavior.v1-value")

    def send(self, key: str, event: UserBehaviorEvent) -> None:
        self.sent.append((key, event))

    def finish(self) -> SendReport:
        failed = sum(1 for key, _ in self.sent if key in self.failing_users)
        return SendReport(acked=len(self.sent) - failed, failed=failed)


def events(count: int) -> list[UserBehaviorEvent]:
    return list(generate(Plan(seed=3, count=count, base_time_ms=1_797_292_800_000)))


def test_ingest_r9_every_message_is_keyed_by_user_id() -> None:
    """[INGEST-R9] 모든 메시지의 키는 값의 user_id다."""
    sender = FakeSender()

    report = send_all(events(300), sender)

    assert report == SendReport(acked=300, failed=0)
    assert all(key == event["user_id"] for key, event in sender.sent)


def test_ingest_r8_nothing_is_sent_when_the_schema_is_not_registered() -> None:
    """[INGEST-R8] 등록된 스키마가 없으면 하나도 보내지 않고 실패한다."""
    sender = FakeSender(registered=False)

    with pytest.raises(SchemaNotRegisteredError):
        send_all(events(10), sender)

    assert sender.sent == []


def test_ingest_r9_command_prints_acked_and_failed_counts(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[INGEST-R9] 명령은 브로커가 확인한 건수와 실패한 건수를 출력한다."""
    sender = FakeSender()

    code = main(
        ["--count", "1000", "--seed", "1"], ENV, lambda: 1_797_292_800_000, lambda _: sender
    )

    assert code == 0
    assert len(sender.sent) == 1000
    assert capsys.readouterr().out.strip() == "acked=1000 failed=0"


def test_ingest_r10_command_fails_when_any_delivery_failed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[INGEST-R10] 전달에 실패한 이벤트가 하나라도 있으면 0이 아닌 종료 코드로 끝난다."""
    all_events = events(50)
    sender = FakeSender(failing_users=frozenset({all_events[0]["user_id"]}))

    code = main(["--count", "50", "--seed", "3"], ENV, lambda: 1_797_292_800_000, lambda _: sender)

    assert code != 0
    out = capsys.readouterr().out.strip()
    assert out.startswith("acked=")
    assert not out.endswith("failed=0")


def test_ingest_r8_command_fails_without_sending_when_schema_is_missing(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[INGEST-R8] 등록된 스키마가 없으면 명령은 보내지 않고 0이 아닌 종료 코드로 끝난다."""
    sender = FakeSender(registered=False)

    code = main(["--count", "5"], ENV, lambda: 1_797_292_800_000, lambda _: sender)

    assert code != 0
    assert sender.sent == []
    assert capsys.readouterr().out.strip() == "acked=0 failed=0"


def test_ingest_r11_command_uses_the_given_base_time_over_the_clock() -> None:
    """[INGEST-R11] 기준 시각을 주면 시계 대신 그 값을 쓴다."""
    first, second = FakeSender(), FakeSender()

    main(["--count", "5", "--base-time-ms", "1000"], ENV, lambda: 111, lambda _: first)
    main(["--count", "5", "--base-time-ms", "1000"], ENV, lambda: 999, lambda _: second)

    assert first.sent == second.sent
    assert first.sent[0][1]["occurred_at"] >= 1000


def test_ingest_r9_command_writes_sent_event_ids_for_verification(tmp_path: Path) -> None:
    """[INGEST-R9] 요청하면 보낸 이벤트의 event_id를 한 줄에 하나씩 파일로 남긴다."""
    sender = FakeSender()
    ids_file = tmp_path / "ids.txt"

    code = main(
        ["--count", "200", "--seed", "5", "--ids-file", str(ids_file)],
        ENV,
        lambda: 1_797_292_800_000,
        lambda _: sender,
    )

    assert code == 0
    written = ids_file.read_text(encoding="utf-8").splitlines()
    assert written == [event["event_id"] for _, event in sender.sent]
    assert len(set(written)) == 200


def test_ingest_r8_command_writes_no_ids_when_nothing_was_sent(tmp_path: Path) -> None:
    """[INGEST-R8] 보내지 못했으면 event_id 파일에도 아무것도 남기지 않는다."""
    ids_file = tmp_path / "ids.txt"

    main(
        ["--count", "5", "--ids-file", str(ids_file)],
        ENV,
        lambda: 1_797_292_800_000,
        lambda _: FakeSender(registered=False),
    )

    assert ids_file.read_text(encoding="utf-8") == ""
