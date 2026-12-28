"""진입점. 인자와 설정을 읽고 부품을 연결해 실행한다.

    uv run python -m tidelake_loadgen --count 1000 --seed 1
    uv run python -m tidelake_loadgen --count 10000 --base-time-ms 1797292800000 \
        --products-file products.txt --events-file events.jsonl

`--products-file`(한 줄에 product_id 하나)을 주면 상품을 그 목록에서 고르고, `--events-file`에는
silver에 있어야 할 이벤트를 JSON 한 줄씩 쓴다. 기대 행 계산(`python -m tidelake_loadgen.enrich`)이
이 파일을 읽는다(ENRICHOPS-R6, R7).

결과는 표준 출력에 한 줄(`acked=<건수> failed=<건수>`)로 낸다. 실패가 있으면 종료 코드가 1이다.
"""

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from pathlib import Path

from tidelake_loadgen.behavior import (
    FaultPlanError,
    FaultRates,
    Message,
    Plan,
    SchemaNotRegisteredError,
    Sender,
    Timing,
    expect,
    generate,
    inject,
    paced,
    plain,
    send_all,
    silver,
    to_json,
    to_lines,
)
from tidelake_loadgen.config import Settings

log = logging.getLogger("tidelake_loadgen")

# 파이프라인은 발생 시각이 도착보다 5분 넘게 앞서면 격리한다. 발생 시각은 지금부터 앞으로 늘어나므로
# 정상 이벤트가 거기에 걸리지 않게 여유를 두고 막는다.
MAX_SPAN_FROM_NOW_MS = 240_000
# 실제 시계와 기다림. 테스트는 대역을 넘긴다.
REAL_TIMING = Timing(clock=time.monotonic, sleep=time.sleep)


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen", description=__doc__)
    parser.add_argument("--count", type=int, required=True, help="보낼 이벤트 수")
    parser.add_argument("--seed", type=int, default=0, help="같은 시드는 같은 이벤트 열을 만든다")
    parser.add_argument(
        "--base-time-ms", type=int, default=None, help="첫 이벤트의 발생 시각. 기본은 현재 시각"
    )
    parser.add_argument(
        "--ids-file",
        type=Path,
        default=None,
        help="보낸 이벤트의 event_id를 한 줄에 하나씩 쓸 파일. 끝에서 끝 검증이 읽는다",
    )
    parser.add_argument(
        "--mean-interval-ms", type=int, default=10, help="이벤트 사이 발생 시각의 평균 간격"
    )
    _add_fault_options(parser)
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="초당 보낼 건수의 상한. 주지 않으면 속도를 제한하지 않는다",
    )
    parser.add_argument(
        "--expect-file",
        type=Path,
        default=None,
        help="파이프라인이 만들어야 할 결과(silver의 event_id, 사유별 격리 건수)를 쓸 JSON 파일",
    )
    parser.add_argument(
        "--products-file",
        type=Path,
        default=None,
        help="상품을 고를 목록 파일(한 줄에 product_id 하나). 없으면 product-0000~0499에서 고른다",
    )
    parser.add_argument(
        "--events-file",
        type=Path,
        default=None,
        help="silver에 있어야 할 이벤트를 JSON 한 줄씩 쓸 파일. 기대 행 계산(enrich)이 읽는다",
    )
    return parser.parse_args(argv)


def _add_fault_options(parser: argparse.ArgumentParser) -> None:
    """일부러 섞을 결함, 상품 쏠림, 늦은 이벤트의 비율."""
    parser.add_argument(
        "--duplicate-rate", type=float, default=0.0, help="같은 event_id로 다시 보낼 비율"
    )
    parser.add_argument(
        "--out-of-order-rate", type=float, default=0.0, help="발생 순서보다 늦게 보낼 비율"
    )
    parser.add_argument(
        "--violation-rate", type=float, default=0.0, help="규칙을 어긴 이벤트로 바꿀 비율"
    )
    parser.add_argument(
        "--undecodable-rate", type=float, default=0.0, help="해독할 수 없는 값으로 바꿀 비율"
    )
    parser.add_argument("--skew-rate", type=float, default=0.0, help="상품 하나로 몰아 보낼 비율")
    parser.add_argument(
        "--late-rate",
        type=float,
        default=0.0,
        help="발생 시각을 10~30분 과거로 옮겨 보낼 비율(판정 기간 안이라 유효하다)",
    )


def read_products(path: Path) -> tuple[str, ...]:
    """상품 목록 파일. 빈 줄과 앞뒤 공백은 무시한다."""
    lines = path.read_text(encoding="utf-8").splitlines()
    return tuple(line.strip() for line in lines if line.strip())


def recorded(messages: Iterable[Message], ids_file: Path | None) -> Iterator[Message]:
    """전송기로 넘어가는 이벤트의 event_id를 파일에 적는다. 파일을 주지 않으면 그대로 넘긴다."""
    if ids_file is None:
        yield from messages
        return
    with ids_file.open("a", encoding="utf-8") as out:
        for message in messages:
            if message.event is not None:
                out.write(message.event["event_id"] + "\n")
            yield message


def fault_rates(args: argparse.Namespace) -> FaultRates:
    return FaultRates(
        duplicate=args.duplicate_rate,
        out_of_order=args.out_of_order_rate,
        violation=args.violation_rate,
        undecodable=args.undecodable_rate,
        skew=args.skew_rate,
        late=args.late_rate,
    )


def write_expectations(args: argparse.Namespace, messages: Iterable[Message]) -> None:
    """기대 결과 파일과 silver 이벤트 파일을 보내기 전에 쓴다(INGEST-R16, ENRICHOPS-R6)."""
    if args.expect_file is not None:
        args.expect_file.write_text(to_json(expect(messages)), encoding="utf-8")
    if args.events_file is not None:
        args.events_file.write_text(to_lines(silver(messages)), encoding="utf-8")


def refused(reason: str) -> int:
    """보내지 않고 끝낸다. 결과 줄의 형식은 지킨다."""
    log.error("보내지 않았다: %s", reason)
    sys.stdout.write("acked=0 failed=0\n")
    return 1


def main(
    argv: list[str],
    env: Mapping[str, str],
    clock_ms: Callable[[], int],
    make_sender: Callable[[Settings], Sender],
    timing: Timing = REAL_TIMING,
) -> int:
    args = parse(argv)
    base = clock_ms() if args.base_time_ms is None else args.base_time_ms
    products = () if args.products_file is None else read_products(args.products_file)
    if args.products_file is not None and not products:
        return refused(f"상품 목록이 비어 있다: {args.products_file}")
    plan = Plan(
        seed=args.seed,
        count=args.count,
        base_time_ms=base,
        mean_interval_ms=args.mean_interval_ms,
        product_ids=products,
    )
    if args.base_time_ms is None and plan.max_span_ms > MAX_SPAN_FROM_NOW_MS:
        return refused(
            f"발생 시각이 지금보다 최대 {plan.max_span_ms}ms 앞선다. --mean-interval-ms를 줄인다"
        )
    if args.rate is not None and args.rate <= 0:
        return refused(f"--rate는 0보다 커야 한다(받은 값: {args.rate})")
    rates = fault_rates(args)
    messages: Iterable[Message]
    if rates.any or args.expect_file is not None or args.events_file is not None:
        try:
            messages = inject(list(generate(plan)), rates, plan.seed, plan.base_time_ms)
        except FaultPlanError as error:
            return refused(str(error))
    else:
        # 결함이 없으면 다 만들어 두지 않고 흘려보낸다. 건수가 커도 메모리가 늘지 않는다.
        messages = plain(generate(plan))
    write_expectations(args, messages)
    sender = make_sender(Settings.from_env(env))
    if args.ids_file is not None:
        # 하나도 보내지 못해도 빈 파일은 남긴다. 검증 쪽이 "0건"과 "파일 없음"을 가르지 않아도 된다.
        args.ids_file.write_text("", encoding="utf-8")
    outgoing = recorded(messages, args.ids_file)
    if args.rate is not None:
        outgoing = paced(outgoing, args.rate, timing)
    try:
        report = send_all(outgoing, sender)
    except SchemaNotRegisteredError as error:
        return refused(f"등록된 스키마가 없다({error})")
    sys.stdout.write(f"acked={report.acked} failed={report.failed}\n")
    return 1 if report.failed else 0


def run() -> int:  # pragma: no cover  # 실제 Kafka에 붙는 조립이다. e2e가 검증한다
    from tidelake_loadgen.behavior.io import (
        KafkaSender,  # 테스트가 Kafka 클라이언트를 싣지 않게 한다
    )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return main(sys.argv[1:], os.environ, lambda: int(time.time() * 1000), KafkaSender)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(run())
