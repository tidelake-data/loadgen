"""진입점. 원천 DB의 테이블 셋(products, customers, orders)에 변경을 만든다.

    uv run python -m tidelake_loadgen.commerce --count 10000 --seed 1 --id-prefix run-1

`--count`는 테이블마다의 변경 수다. 결과는 표준 출력에 테이블마다 한 줄
(`<테이블> inserted=<건수> updated=<건수> deleted=<건수>`)로 낸다.
같은 접두사로 두 번 실행하면 같은 키를 다시 넣으려다 기본 키 오류로 멈춘다.
실행마다 접두사를 바꾼다.
"""

import argparse
import logging
import os
import sys
from collections.abc import Callable, Mapping

from tidelake_loadgen.commerce.apply import Store, apply_all
from tidelake_loadgen.commerce.generate import changes
from tidelake_loadgen.commerce.model import TABLES, Counts, Mix, Table
from tidelake_loadgen.config import DatabaseSettings

log = logging.getLogger("tidelake_loadgen.commerce")


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen.commerce", description=__doc__)
    parser.add_argument("--count", type=int, required=True, help="테이블마다 만들 변경 수")
    parser.add_argument("--seed", type=int, default=0, help="같은 시드는 같은 변경 열을 만든다")
    parser.add_argument("--id-prefix", default="run", help="이 실행이 넣는 행의 키 접두사")
    parser.add_argument("--insert-rate", type=float, default=Mix().insert, help="삽입의 비율")
    parser.add_argument("--update-rate", type=float, default=Mix().update, help="수정의 비율")
    parser.add_argument("--delete-rate", type=float, default=Mix().delete, help="삭제의 비율")
    return parser.parse_args(argv)


def report(counts: Mapping[Table, Counts]) -> None:
    for table in TABLES:
        found = counts[table]
        sys.stdout.write(
            f"{table} inserted={found.inserted} updated={found.updated} deleted={found.deleted}\n"
        )


def main(
    argv: list[str], env: Mapping[str, str], open_store: Callable[[DatabaseSettings], Store]
) -> int:
    args = parse(argv)
    mix = Mix(insert=args.insert_rate, update=args.update_rate, delete=args.delete_rate)
    try:
        # 비율이 틀리면 DB에 붙기 전에 끝낸다. 생성은 처음 꺼낼 때 인자를 본다.
        planned = list(changes(args.count, args.seed, mix, args.id_prefix))
    except ValueError as error:
        log.error("만들지 않았다: %s", error)
        report(dict.fromkeys(TABLES, Counts()))
        return 1
    report(apply_all(planned, open_store(DatabaseSettings.from_env(env))))
    return 0


def run() -> int:  # pragma: no cover  # 실제 DB에 붙는 조립이다. e2e가 검증한다
    from tidelake_loadgen.commerce.io import (
        PostgresStore,  # 테스트가 DB 클라이언트를 싣지 않게 한다
    )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return main(sys.argv[1:], os.environ, PostgresStore)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(run())
