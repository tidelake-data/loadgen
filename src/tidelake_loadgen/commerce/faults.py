"""CDC 토픽에 넣을 결함 레코드를 만들고 보낸다(CDCOPS-R3).

    uv run python -m tidelake_loadgen.commerce.faults --count 20 --seed 7 --expect-file f.json

잡 `cdc-tables`가 읽지 못하는 레코드와 규칙을 어긴 레코드를 격리하는지(CDCOPS-R1, R2, R5)
건수로 확인하려고 일부러 넣는다. 결과는 표준 출력에 한 줄(`acked=<건수> failed=<건수>`)로 낸다.

생성(`plan`, `payload`, `to_json`)은 입출력, 시계, 전역 난수를 쓰지 않는다. 시드와 건수가 같으면
레코드와 기대 파일이 같다. Kafka와 레지스트리는 `faults_io`가 맡고 `run`만 그것을 싣는다.
"""

import argparse
import json
import logging
import os
import random
import sys
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, Protocol

from tidelake_loadgen.commerce.contract import (
    CHANGE_TOPICS,
    CustomerChange,
    OrderChange,
    ProductChange,
)
from tidelake_loadgen.commerce.model import TABLES, Table
from tidelake_loadgen.config import Settings

log = logging.getLogger("tidelake_loadgen.commerce.faults")

# 격리 사유. 코드는 메인 레포 spec 015의 CDCOPS-R1, R2와 같다.
UNDECODABLE: Final = "UNDECODABLE"
UNKNOWN_OP: Final = "UNKNOWN_OP"
MISSING_POSITION: Final = "MISSING_POSITION"
INVALID_TIMESTAMP: Final = "INVALID_TIMESTAMP"
# 번호 순서로 돌아가며 쓴다. 테이블 셋과 주기가 달라(4와 3) 12건마다 모든 조합이 한 번씩 나온다.
REASONS: Final = (UNDECODABLE, UNKNOWN_OP, MISSING_POSITION, INVALID_TIMESTAMP)

VALID_OPS: Final = ("c", "u", "d", "r")
# None은 op가 없는 경우다. 나머지는 c, u, d, r이 아닌 문자열이다.
UNKNOWN_OPS: Final = (None, "x", "insert", "C", "")
INVALID_TIMES: Final = ("yesterday", "2026-13-01T00:00:00Z", "27/12/2026 09:00", "")
# Confluent 직렬화의 머리(형식 표시 0x00과 스키마 번호 4바이트).
HEADER_SIZE: Final = 5
# 레지스트리가 쓰지 않는 스키마 번호(0xFFFFFFFF). 형식 표시는 맞지만 해독할 수 없다.
UNKNOWN_SCHEMA_HEADER: Final = b"\x00\xff\xff\xff\xff"
# 결함 레코드의 시각. 실제 시각에 기대지 않아 재현된다(2026-12-27T00:00:00Z).
FAULT_TIME_MS: Final = 1_798_329_600_000
MAX_LSN: Final = 1 << 40

ChangeRecord = ProductChange | CustomerChange | OrderChange


@dataclass(frozen=True, slots=True)
class Fault:
    """CDC 토픽에 넣을 결함 레코드 하나와 잡이 내려야 할 격리 사유.

    record가 있으면 계약의 스키마로 직렬화해 보낸다(truncated면 직렬화한 값을 자른다).
    없으면 raw를 그대로 보낸다.
    """

    topic: str
    key: str
    reason: str
    record: ChangeRecord | None = None
    raw: bytes = b""
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class Sent:
    """브로커가 확인한 건수와 전달에 실패한 건수."""

    acked: int
    failed: int


class SubjectNotRegisteredError(Exception):
    """주제에 등록된 스키마가 없다. 생산자는 등록하지 않으므로 보내지 않는다."""


class FaultSink(Protocol):
    def prepare(self, topics: list[str]) -> None:
        """토픽마다 주제의 최신 스키마를 확인한다. 없으면 SubjectNotRegisteredError."""

    def serialize(self, topic: str, record: ChangeRecord) -> bytes:
        """주제의 최신 스키마로 Confluent 형식의 값을 만든다."""

    def send(self, topic: str, key: str, value: bytes) -> None: ...

    def finish(self) -> Sent:
        """남은 전송을 끝내고 결과를 돌려준다."""


def _iso(ms: int) -> str:
    """커넥터가 timestamptz를 내보내는 형식(ISO-8601, UTC, 마이크로초)."""
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True, slots=True)
class _Meta:
    """커넥터가 붙이는 필드와 updated_at. 사유마다 이 중 하나만 틀린다."""

    op: str | None
    source_lsn: int | None
    updated_at: str


def _record(table: Table, key: str, meta: _Meta, rng: random.Random) -> ChangeRecord:
    """계약의 스키마에 맞는 레코드. 기본 키는 메시지 키라 원천의 행과 겹치지 않는다."""
    if table == "products":
        return ProductChange(
            product_id=key,
            name=f"결함 {key}",
            category=rng.choice(("books", "fashion", "grocery")),
            price=rng.randint(1, 500) * 100,
            status="ON_SALE",
            updated_at=meta.updated_at,
            op=meta.op,
            source_lsn=meta.source_lsn,
            source_ts_ms=FAULT_TIME_MS,
        )
    if table == "customers":
        return CustomerChange(
            customer_id=key,
            grade=rng.choice(("BASIC", "GOLD")),
            region=rng.choice(("seoul", "busan")),
            status="ACTIVE",
            updated_at=meta.updated_at,
            op=meta.op,
            source_lsn=meta.source_lsn,
            source_ts_ms=FAULT_TIME_MS,
        )
    quantity = rng.randint(1, 5)
    return OrderChange(
        order_id=key,
        customer_id=f"{key}-customer",
        product_id=f"{key}-product",
        quantity=quantity,
        amount=quantity * rng.randint(1, 500) * 100,
        status="CREATED",
        ordered_at=_iso(FAULT_TIME_MS),
        updated_at=meta.updated_at,
        op=meta.op,
        source_lsn=meta.source_lsn,
        source_ts_ms=FAULT_TIME_MS,
    )


def _meta(reason: str, rng: random.Random) -> _Meta:
    """사유의 규칙 하나만 어기는 메타 값. 나머지는 정상이다(CDCOPS-R2의 먼저 걸리는 하나)."""
    op: str | None = rng.choice(VALID_OPS)
    lsn: int | None = rng.randint(1, MAX_LSN)
    updated_at = _iso(FAULT_TIME_MS)
    if reason == UNKNOWN_OP:
        op = rng.choice(UNKNOWN_OPS)
    elif reason == MISSING_POSITION:
        lsn = None
    elif reason == INVALID_TIMESTAMP:
        updated_at = rng.choice(INVALID_TIMES)
    return _Meta(op=op, source_lsn=lsn, updated_at=updated_at)


def _undecodable(topic: str, key: str, turn: int, record: ChangeRecord) -> Fault:
    """형식 표시가 없는 값, 등록되지 않은 스키마 번호의 값, 잘린 값을 돌아가며 만든다(CDCOPS-R1)."""
    variant = turn % 3
    if variant == 0:
        return Fault(topic, key, UNDECODABLE, raw=f"not-avro-{key}".encode())
    if variant == 1:
        return Fault(topic, key, UNDECODABLE, raw=UNKNOWN_SCHEMA_HEADER + key.encode())
    return Fault(topic, key, UNDECODABLE, record=record, truncated=True)


def plan(count: int, seed: int) -> tuple[Fault, ...]:
    """결함 레코드 count건을 보낼 순서대로 만든다. 키는 `fault-<시드>-<번호>`다.

    CDC 토픽은 압축 토픽이라 키 없는 메시지를 브로커가 거부한다.
    """
    if count < 0:
        raise ValueError(f"건수는 0 이상이어야 한다(받은 값: {count})")
    # 원천 변경을 만드는 난수와 섞이지 않게 따로 둔다. 암호용이 아니라 재현용이다.
    rng = random.Random(f"cdc-faults:{seed}")  # noqa: S311
    faults: list[Fault] = []
    for index in range(count):
        table = TABLES[index % len(TABLES)]
        topic = CHANGE_TOPICS[table]
        key = f"fault-{seed}-{index + 1}"
        reason = REASONS[index % len(REASONS)]
        record = _record(table, key, _meta(reason, rng), rng)
        if reason == UNDECODABLE:
            faults.append(_undecodable(topic, key, index // len(REASONS), record))
        else:
            faults.append(Fault(topic, key, reason, record=record))
    return tuple(faults)


def payload(fault: Fault, serialize: Callable[[str, ChangeRecord], bytes]) -> bytes:
    """보낼 값의 바이트.

    잘린 값은 머리를 남기고 본문의 뒤 절반을 버린다. 끝 필드를 읽지 못해 해독할 수 없다.
    """
    if fault.record is None:
        return fault.raw
    encoded = serialize(fault.topic, fault.record)
    if not fault.truncated:
        return encoded
    return encoded[: HEADER_SIZE + (len(encoded) - HEADER_SIZE) // 2]


def to_json(faults: Sequence[Fault], seed: int) -> str:
    """기대 파일. 같은 결함 목록은 글자까지 같게 키를 이름 순서로 적는다."""
    counted = Counter(fault.reason for fault in faults)
    return json.dumps(
        {
            "key_prefix": f"fault-{seed}-",
            "quarantined": {reason: counted[reason] for reason in sorted(REASONS)},
            "sent": len(faults),
        },
        ensure_ascii=False,
        indent=2,
    )


def parse(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen.commerce.faults", description=__doc__)
    parser.add_argument("--count", type=int, required=True, help="넣을 결함 레코드 수")
    parser.add_argument("--seed", type=int, default=0, help="같은 시드는 같은 레코드를 만든다")
    parser.add_argument(
        "--expect-file", type=Path, default=None, help="사유별 격리 건수를 쓸 JSON 파일"
    )
    return parser.parse_args(argv)


def refused(reason: object) -> int:
    """보내지 않고 끝낸다. 결과 줄의 형식은 지킨다."""
    log.error("보내지 않았다: %s", reason)
    sys.stdout.write("acked=0 failed=0\n")
    return 1


def main(
    argv: list[str], env: Mapping[str, str], make_sink: Callable[[Settings], FaultSink]
) -> int:
    args = parse(argv)
    try:
        faults = plan(args.count, args.seed)
    except ValueError as error:
        return refused(error)
    if args.expect_file is not None:
        args.expect_file.write_text(to_json(faults, args.seed), encoding="utf-8")
    sink = make_sink(Settings.for_cdc_fault(env))
    try:
        sink.prepare(list(CHANGE_TOPICS.values()))
    except SubjectNotRegisteredError as error:
        return refused(f"등록된 스키마가 없다({error})")
    for fault in faults:
        sink.send(fault.topic, fault.key, payload(fault, sink.serialize))
    sent = sink.finish()
    sys.stdout.write(f"acked={sent.acked} failed={sent.failed}\n")
    return 1 if sent.failed else 0


def run() -> int:  # pragma: no cover  # 실제 Kafka에 붙는 조립이다. e2e가 검증한다
    from tidelake_loadgen.commerce.faults_io import (
        KafkaFaultSink,  # 테스트가 Kafka 클라이언트를 싣지 않게 한다
    )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return main(sys.argv[1:], os.environ, KafkaFaultSink)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(run())
