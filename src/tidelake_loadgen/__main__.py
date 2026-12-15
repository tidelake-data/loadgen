"""진입점. 인자와 설정을 읽고 부품을 연결해 실행한다.

    uv run python -m tidelake_loadgen --count 1000 --seed 1

결과는 표준 출력에 한 줄(`acked=<건수> failed=<건수>`)로 낸다. 실패가 있으면 종료 코드가 1이다.
"""

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Mapping

from tidelake_loadgen.behavior import (
    Plan,
    SchemaNotRegisteredError,
    Sender,
    SendReport,
    generate,
    send_all,
)
from tidelake_loadgen.config import Settings

log = logging.getLogger("tidelake_loadgen")


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen", description=__doc__)
    parser.add_argument("--count", type=int, required=True, help="보낼 이벤트 수")
    parser.add_argument("--seed", type=int, default=0, help="같은 시드는 같은 이벤트 열을 만든다")
    parser.add_argument(
        "--base-time-ms", type=int, default=None, help="첫 이벤트의 발생 시각. 기본은 현재 시각"
    )
    return parser.parse_args(argv)


def main(
    argv: list[str],
    env: Mapping[str, str],
    clock_ms: Callable[[], int],
    make_sender: Callable[[Settings], Sender],
) -> int:
    args = parse(argv)
    base = clock_ms() if args.base_time_ms is None else args.base_time_ms
    plan = Plan(seed=args.seed, count=args.count, base_time_ms=base)
    sender = make_sender(Settings.from_env(env))
    try:
        report = send_all(generate(plan), sender)
    except SchemaNotRegisteredError as error:
        log.error("등록된 스키마가 없어 보내지 않았다: %s", error)
        report = SendReport(acked=0, failed=0)
        sys.stdout.write(f"acked={report.acked} failed={report.failed}\n")
        return 1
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
