"""진입점. 원천 DB의 테이블 셋(products, customers, orders)에 변경을 만든다.

    uv run python -m tidelake_loadgen.commerce --count 10000 --seed 1 --id-prefix run-1
    uv run python -m tidelake_loadgen.commerce --count 10000 --id-prefix run-2 --rate 100
    uv run python -m tidelake_loadgen.commerce --count 3000 --id-prefix run-3 --rate 60 \
        --history-file history.jsonl

`--count`는 테이블마다의 변경 수다. 결과는 표준 출력에 테이블마다 한 줄
(`<테이블> inserted=<건수> updated=<건수> deleted=<건수>`)로 낸다.
같은 접두사로 두 번 실행하면 같은 키를 다시 넣으려다 기본 키 오류로 멈춘다.
실행마다 접두사를 바꾼다.

`--history-file`을 주면 적용한 변경마다 JSON 한 줄(형식은 `tidelake_loadgen.history`)을 바로 쓴다.
기대 행 계산(`python -m tidelake_loadgen.enrich`)이 이 파일을 읽는다(ENRICHOPS-R5, R7).
"""

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import TextIO

from tidelake_loadgen.commerce.apply import Store, apply_all
from tidelake_loadgen.commerce.generate import changes
from tidelake_loadgen.commerce.model import TABLES, Change, Counts, Mix, Table
from tidelake_loadgen.config import DatabaseSettings
from tidelake_loadgen.history import HistoryEntry, to_line
from tidelake_loadgen.pacing import Timing, paced

log = logging.getLogger("tidelake_loadgen.commerce")
# 실제 시계와 기다림. 테스트는 대역을 넘긴다.
REAL_TIMING = Timing(clock=time.monotonic, sleep=time.sleep)


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen.commerce", description=__doc__)
    parser.add_argument("--count", type=int, required=True, help="테이블마다 만들 변경 수")
    parser.add_argument("--seed", type=int, default=0, help="같은 시드는 같은 변경 열을 만든다")
    parser.add_argument("--id-prefix", default="run", help="이 실행이 넣는 행의 키 접두사")
    parser.add_argument("--insert-rate", type=float, default=Mix().insert, help="삽입의 비율")
    parser.add_argument("--update-rate", type=float, default=Mix().update, help="수정의 비율")
    parser.add_argument("--delete-rate", type=float, default=Mix().delete, help="삭제의 비율")
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="초당 적용할 변경 수(테이블 셋의 합)의 상한. 주지 않으면 속도를 제한하지 않는다",
    )
    parser.add_argument(
        "--history-file",
        type=Path,
        default=None,
        help="적용한 변경마다 종류, 키, 값, DB가 정한 시각을 JSON 한 줄씩 쓸 파일(새로 쓴다)",
    )
    return parser.parse_args(argv)


def report(counts: Mapping[Table, Counts]) -> None:
    for table in TABLES:
        found = counts[table]
        sys.stdout.write(
            f"{table} inserted={found.inserted} updated={found.updated} deleted={found.deleted}\n"
        )


def refused(reason: object) -> int:
    """DB에 붙지 않고 끝낸다. 결과 줄의 형식은 지킨다."""
    log.error("만들지 않았다: %s", reason)
    report(dict.fromkeys(TABLES, Counts()))
    return 1


def main(
    argv: list[str],
    env: Mapping[str, str],
    open_store: Callable[[DatabaseSettings], Store],
    timing: Timing = REAL_TIMING,
) -> int:
    args = parse(argv)
    if args.rate is not None and args.rate <= 0:
        return refused(f"--rate는 0보다 커야 한다(받은 값: {args.rate})")
    mix = Mix(insert=args.insert_rate, update=args.update_rate, delete=args.delete_rate)
    try:
        # 비율이 틀리면 DB에 붙기 전에 끝낸다. 생성은 처음 꺼낼 때 인자를 본다.
        planned: Iterable[Change] = list(changes(args.count, args.seed, mix, args.id_prefix))
    except ValueError as error:
        return refused(error)
    if args.rate is not None:
        # 변경을 만드는 도중에 커넥터를 켜거나 Pod를 지우는 검증이 쓴다(CDCOPS-R10, R11).
        planned = paced(planned, args.rate, timing)
    store = open_store(DatabaseSettings.from_env(env))
    if args.history_file is None:
        report(apply_all(planned, store))
        return 0
    with args.history_file.open("w", encoding="utf-8") as out:
        report(apply_all(planned, store, lambda found: _write(out, found)))
    return 0


def _write(out: TextIO, found: HistoryEntry) -> None:
    """한 줄을 쓰고 바로 내보낸다. e2e가 실행 도중에 그때까지의 상품을 읽는다(design 014)."""
    out.write(to_line(found) + "\n")
    out.flush()


def run() -> int:  # pragma: no cover  # 실제 DB에 붙는 조립이다. e2e가 검증한다
    from tidelake_loadgen.commerce.io import (
        PostgresStore,  # 테스트가 DB 클라이언트를 싣지 않게 한다
    )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return main(sys.argv[1:], os.environ, PostgresStore)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(run())
