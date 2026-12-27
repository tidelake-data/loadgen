"""원천 테이블에 계약에 없는 컬럼을 더하거나 지운다(CDCOPS-R6).

    uv run python -m tidelake_loadgen.commerce.schema add --table products --column note
    uv run python -m tidelake_loadgen.commerce.schema drop --table products --column note

커넥터가 계약의 컬럼만 싣는지(`column.include.list`) 확인하는 상황을 만든다. 타입은 text,
null 허용으로 고정한다. 계정은 테이블 정의를 바꾸는 `migrator`다(CDC-R2). 계약의 컬럼은 거부한다.
그 변경은 런북(메인 레포 docs/runbooks/source-schema-change.md)의 절차를 거친다.
결과는 표준 출력에 한 줄(`<테이블> <add|drop> column=<이름>`)로 낸다.
"""

import argparse
import logging
import os
import re
import sys
from collections.abc import Callable, Mapping
from typing import Protocol

from tidelake_loadgen.commerce.contract import SOURCE_COLUMNS
from tidelake_loadgen.commerce.model import TABLES, ColumnChange
from tidelake_loadgen.config import DatabaseSettings

log = logging.getLogger("tidelake_loadgen.commerce.schema")

# 따옴표 없이 쓸 수 있는 PostgreSQL 이름(소문자로 시작, 63바이트 이하).
# 대소문자나 기호가 섞인 이름은 다른 도구가 따옴표를 빠뜨리면 다른 컬럼을 가리키므로 받지 않는다.
COLUMN_NAME = re.compile(r"[a-z_][a-z0-9_]{0,62}")


class SchemaEditor(Protocol):
    def alter(self, change: ColumnChange) -> None:
        """테이블 정의를 바꾸고 커밋한다."""


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen.commerce.schema", description=__doc__)
    parser.add_argument("action", choices=("add", "drop"), help="컬럼을 더할지 지울지")
    parser.add_argument("--table", choices=TABLES, required=True, help="원천 테이블")
    parser.add_argument("--column", required=True, help="계약에 없는 컬럼의 이름")
    return parser.parse_args(argv)


def checked(change: ColumnChange) -> str | None:
    """바꿀 수 없는 이유. 바꿀 수 있으면 None이다."""
    if not COLUMN_NAME.fullmatch(change.column):
        return (
            f"컬럼 이름은 소문자로 시작하는 63자 이하의 이름이어야 한다(받은 값: {change.column!r})"
        )
    if change.column in SOURCE_COLUMNS[change.table]:
        return f"{change.table}.{change.column}은 계약의 컬럼이다. 계약 변경의 절차를 거친다"
    return None


def main(
    argv: list[str],
    env: Mapping[str, str],
    open_editor: Callable[[DatabaseSettings], SchemaEditor],
) -> int:
    args = parse(argv)
    change = ColumnChange(action=args.action, table=args.table, column=args.column)
    reason = checked(change)
    if reason is not None:
        log.error("바꾸지 않았다: %s", reason)
        return 1
    open_editor(DatabaseSettings.for_migrator(env)).alter(change)
    sys.stdout.write(f"{change.table} {change.action} column={change.column}\n")
    return 0


def run() -> int:  # pragma: no cover  # 실제 DB에 붙는 조립이다. e2e가 검증한다
    from tidelake_loadgen.commerce.io import (
        PostgresSchemaEditor,  # 테스트가 DB 클라이언트를 싣지 않게 한다
    )

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return main(sys.argv[1:], os.environ, PostgresSchemaEditor)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(run())
