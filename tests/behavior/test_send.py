"""전송 흐름과 명령의 검증(INGEST-R8~R10, R13~R20). Kafka 대신 가짜 전송기를 쓴다."""

import json
from pathlib import Path

import pytest

from tidelake_loadgen.__main__ import main
from tidelake_loadgen.behavior import (
    HOT_PRODUCT,
    UNDECODABLE,
    VALID,
    Message,
    Plan,
    SchemaNotRegisteredError,
    SendReport,
    Timing,
    UserBehaviorEvent,
    generate,
    paced,
    plain,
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
        self.raw: list[tuple[str, bytes]] = []

    def prepare(self) -> None:
        if not self.registered:
            raise SchemaNotRegisteredError("commerce.behavior.v1-value")

    def send(self, key: str, event: UserBehaviorEvent) -> None:
        self.sent.append((key, event))

    def send_raw(self, key: str, value: bytes) -> None:
        self.raw.append((key, value))

    def finish(self) -> SendReport:
        failed = sum(1 for key, _ in self.sent if key in self.failing_users)
        return SendReport(acked=len(self.sent) + len(self.raw) - failed, failed=failed)


def events(count: int) -> list[UserBehaviorEvent]:
    return list(generate(Plan(seed=3, count=count, base_time_ms=1_797_292_800_000)))


def test_ingest_r9_every_message_is_keyed_by_user_id() -> None:
    """[INGEST-R9] 모든 메시지의 키는 값의 user_id다."""
    sender = FakeSender()

    report = send_all(plain(events(300)), sender)

    assert report == SendReport(acked=300, failed=0)
    assert all(key == event["user_id"] for key, event in sender.sent)


def test_ingest_r8_nothing_is_sent_when_the_schema_is_not_registered() -> None:
    """[INGEST-R8] 등록된 스키마가 없으면 하나도 보내지 않고 실패한다."""
    sender = FakeSender(registered=False)

    with pytest.raises(SchemaNotRegisteredError):
        send_all(plain(events(10)), sender)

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


NOW = 1_797_292_800_000


def run(args: list[str], sender: FakeSender) -> int:
    return main(args, ENV, lambda: NOW, lambda _: sender)


def test_ingest_r15_undecodable_message_is_sent_as_its_raw_bytes() -> None:
    """[INGEST-R15] 해독할 수 없는 메시지는 직렬화를 거치지 않고 바이트 그대로 나간다."""
    sender = FakeSender()
    event = events(1)[0]
    messages = [
        Message(key="user-000001", verdict=UNDECODABLE, raw=b"not-avro"),
        Message(key=event["user_id"], verdict=VALID, event=event),
    ]

    report = send_all(messages, sender)

    assert sender.raw == [("user-000001", b"not-avro")]
    assert sender.sent == [(event["user_id"], event)]
    assert report == SendReport(acked=2, failed=0)


def test_ingest_r13_command_without_rates_sends_the_plain_sequence() -> None:
    """[INGEST-R13] 비율을 주지 않으면 3단계와 같은 이벤트 열이 나간다."""
    sender = FakeSender()

    run(["--count", "300", "--seed", "3", "--base-time-ms", str(NOW)], sender)

    assert [event for _, event in sender.sent] == events(300)
    assert sender.raw == []


def test_ingest_r13_command_resends_the_given_share(capsys: pytest.CaptureFixture[str]) -> None:
    """[INGEST-R13] 중복 비율 10%로 1,000건이면 1,100건이 나가고 고유 event_id는 1,000개다."""
    sender = FakeSender()

    code = run(["--count", "1000", "--seed", "1", "--duplicate-rate", "0.1"], sender)

    assert code == 0
    assert len(sender.sent) == 1100
    assert len({event["event_id"] for _, event in sender.sent}) == 1000
    assert capsys.readouterr().out.strip() == "acked=1100 failed=0"


def test_ingest_r14_r15_command_mixes_disorder_violations_and_garbage() -> None:
    """[INGEST-R14][INGEST-R15] 명령의 비율 옵션이 순서 뒤바뀜, 규칙 위반, 해독 불가를 섞는다."""
    sender = FakeSender()

    code = run(
        [
            "--count", "1000", "--seed", "1",
            "--out-of-order-rate", "0.1", "--violation-rate", "0.04", "--undecodable-rate", "0.01",
        ],
        sender,
    )  # fmt: skip

    assert code == 0
    assert len(sender.raw) == 10
    assert len(sender.sent) == 990
    stamps = [event["occurred_at"] for _, event in sender.sent]
    assert stamps != sorted(stamps)
    assert sum(1 for _, event in sender.sent if event["product_id"] is None) == 10


def test_ingest_r17_r18_command_skews_products_and_backdates_events() -> None:
    """[INGEST-R17][INGEST-R18] 명령의 비율 옵션이 상품을 몰고 늦은 이벤트를 섞는다."""
    sender = FakeSender()

    code = run(
        ["--count", "1000", "--seed", "1", "--skew-rate", "0.5", "--late-rate", "0.05"], sender
    )

    assert code == 0
    assert len(sender.sent) == 1000
    assert sum(1 for _, event in sender.sent if event["product_id"] == HOT_PRODUCT) == 500
    assert sum(1 for _, event in sender.sent if event["occurred_at"] < NOW) == 50


def test_ingest_r16_command_writes_the_expected_result_file(tmp_path: Path) -> None:
    """[INGEST-R16] 요청하면 기대 결과를 파일로 남기고, 건수의 합이 보낸 메시지 수와 같다."""
    sender = FakeSender()
    expect_file = tmp_path / "expected.json"
    args = [
        "--count", "1000", "--seed", "9", "--expect-file", str(expect_file),
        "--duplicate-rate", "0.05", "--violation-rate", "0.02", "--undecodable-rate", "0.001",
    ]  # fmt: skip

    code = run(args, sender)

    assert code == 0
    expected = json.loads(expect_file.read_text(encoding="utf-8"))
    assert expected["sent"] == len(sender.sent) + len(sender.raw) == 1050
    assert expected["duplicates"] == 50
    assert expected["quarantined"]["UNDECODABLE"] == 1
    total = len(expected["silver_event_ids"]) + sum(expected["quarantined"].values())
    assert total + expected["duplicates"] == expected["sent"]
    counted = sum(row["event_count"] for row in expected["gold"]["behavior_counts_1m"])
    assert counted == len(expected["silver_event_ids"])


def test_ingest_r16_same_arguments_write_the_same_file(tmp_path: Path) -> None:
    """[INGEST-R16] 시드와 비율이 같으면 보내는 때가 달라도 silver와 격리의 기대 결과가 같다."""
    first, second = tmp_path / "a.json", tmp_path / "b.json"
    rates = ["--duplicate-rate", "0.05", "--violation-rate", "0.04"]

    main(["--count", "500", "--expect-file", str(first), *rates], ENV, lambda: NOW, FakeSenderOf)
    main(
        ["--count", "500", "--expect-file", str(second), *rates],
        ENV,
        lambda: NOW + 86_400_000,
        FakeSenderOf,
    )

    now = json.loads(first.read_text(encoding="utf-8"))
    tomorrow = json.loads(second.read_text(encoding="utf-8"))
    # gold의 값은 구간의 시각을 가지므로 보내는 때를 따라 달라진다(INGEST-R19).
    assert now.pop("gold") != tomorrow.pop("gold")
    assert now == tomorrow


def FakeSenderOf(_settings: object) -> FakeSender:  # 전송기를 만드는 자리에 넣는 대역이다
    return FakeSender()


def test_ingest_r15_command_refuses_a_fault_plan_it_cannot_build(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[INGEST-R15] 넣을 수 없는 비율이면 하나도 보내지 않고 0이 아닌 종료 코드로 끝난다."""
    sender = FakeSender()

    code = run(["--count", "100", "--out-of-order-rate", "0.9"], sender)

    assert code != 0
    assert sender.sent == []
    assert capsys.readouterr().out.strip() == "acked=0 failed=0"


def test_command_refuses_a_plan_whose_timestamps_would_run_into_the_future(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """지금을 기준으로 4분 넘게 앞서는 발생 시각이 생기는 계획은 보내지 않는다.

    미래 시각 판정(5분)에 정상 이벤트가 걸리지 않게 한다. 간격을 줄이면 보낼 수 있다.
    """
    refused, allowed = FakeSender(), FakeSender()

    code = run(["--count", "100000"], refused)
    code_with_interval = run(["--count", "100000", "--mean-interval-ms", "1"], allowed)

    assert code != 0
    assert refused.sent == []
    assert code_with_interval == 0
    assert len(allowed.sent) == 100_000
    assert max(event["occurred_at"] for _, event in allowed.sent) < NOW + 240_000
    assert capsys.readouterr().out.splitlines()[0] == "acked=0 failed=0"


def test_command_allows_a_long_plan_when_the_base_time_is_given() -> None:
    """기준 시각을 직접 주면 발생 시각의 폭을 막지 않는다(과거 구간을 만드는 경우)."""
    sender = FakeSender()

    code = run(["--count", "30000", "--base-time-ms", "1000"], sender)

    assert code == 0
    assert len(sender.sent) == 30_000


class FakeTime:
    """시계와 기다림의 대역. 기다린 만큼만 시각이 간다."""

    def __init__(self, step: float = 0.0) -> None:
        self.now = 1000.0
        self.step = step
        self.sleeps: list[float] = []

    def clock(self) -> float:
        # step을 주면 시계를 볼 때마다 그만큼 지나 있다(보내는 쪽이 느린 경우).
        self.now += self.step
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    @property
    def timing(self) -> Timing:
        return Timing(clock=self.clock, sleep=self.sleep)


def test_ingest_r20_paced_send_takes_at_least_count_over_rate() -> None:
    """[INGEST-R20] 속도를 주면 보내는 데 걸린 시간이 건수 / 초당 건수보다 짧지 않다."""
    fake = FakeTime()
    sender = FakeSender()

    report = send_all(paced(plain(events(100)), 50, fake.timing), sender)

    assert report == SendReport(acked=100, failed=0)
    assert fake.now - 1000.0 == pytest.approx(100 / 50)
    assert all(seconds > 0 for seconds in fake.sleeps)


def test_ingest_r20_paced_send_does_not_wait_when_it_is_already_behind() -> None:
    """[INGEST-R20] 정한 속도보다 이미 느리면 기다리지 않고 보낸다."""
    fake = FakeTime(step=1.0)
    sender = FakeSender()

    send_all(paced(plain(events(20)), 50, fake.timing), sender)

    assert len(sender.sent) == 20
    assert fake.sleeps == []


def test_ingest_r20_command_paces_without_changing_the_events() -> None:
    """[INGEST-R20] `--rate`를 줘도 보내는 이벤트 열은 같고, 주지 않으면 기다리지 않는다."""
    arguments = ["--count", "200", "--seed", "5", "--base-time-ms", "1797292800000"]
    unpaced, paced_sender = FakeSender(), FakeSender()
    idle, fake = FakeTime(), FakeTime()

    main(arguments, ENV, lambda: 0, lambda _: unpaced, idle.timing)
    code = main([*arguments, "--rate", "100"], ENV, lambda: 0, lambda _: paced_sender, fake.timing)

    assert code == 0
    assert paced_sender.sent == unpaced.sent
    assert idle.sleeps == []
    assert fake.now - 1000.0 >= 200 / 100


@pytest.mark.parametrize("rate", ["0", "-5"])
def test_ingest_r20_command_refuses_a_rate_that_is_not_positive(
    rate: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """[INGEST-R20] 0 이하의 속도는 보내지 않고 실패한다."""
    sender = FakeSender()

    code = main(["--count", "10", "--rate", rate], ENV, lambda: 0, lambda _: sender)

    assert code == 1
    assert sender.sent == []
    assert capsys.readouterr().out.strip() == "acked=0 failed=0"
