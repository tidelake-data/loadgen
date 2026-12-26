"""원천 DB(PostgreSQL)에 붙는 어댑터. 판정 로직을 두지 않는다. 실제 클러스터에서 e2e가 검증한다."""

from types import TracebackType
from typing import Any, Self

import psycopg
from psycopg import sql

from tidelake_loadgen.commerce.model import (
    INSERT_TIME_COLUMNS,
    KEY_COLUMN,
    UPDATE_TIME_COLUMN,
    Change,
    Row,
)
from tidelake_loadgen.config import DatabaseSettings

NOW = sql.SQL("now()")
COMMA = sql.SQL(", ")


def _table(row: Row) -> sql.Composed:
    return sql.SQL("public.{}").format(sql.Identifier(row.table))


def insert(row: Row) -> tuple[sql.Composed, tuple[object, ...]]:
    names = [KEY_COLUMN[row.table], *(name for name, _ in row.values)]
    times = INSERT_TIME_COLUMNS[row.table]
    statement = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        _table(row),
        COMMA.join(sql.Identifier(name) for name in (*names, *times)),
        COMMA.join([*(sql.Placeholder() for _ in names), *(NOW for _ in times)]),
    )
    return statement, (row.key, *(value for _, value in row.values))


def update(row: Row) -> tuple[sql.Composed, tuple[object, ...]]:
    assignments = [
        *(sql.SQL("{} = %s").format(sql.Identifier(name)) for name, _ in row.values),
        sql.SQL("{} = now()").format(sql.Identifier(UPDATE_TIME_COLUMN)),
    ]
    statement = sql.SQL("UPDATE {} SET {} WHERE {} = %s").format(
        _table(row), COMMA.join(assignments), sql.Identifier(KEY_COLUMN[row.table])
    )
    return statement, (*(value for _, value in row.values), row.key)


def delete(row: Row) -> tuple[sql.Composed, tuple[object, ...]]:
    statement = sql.SQL("DELETE FROM {} WHERE {} = %s").format(
        _table(row), sql.Identifier(KEY_COLUMN[row.table])
    )
    return statement, (row.key,)


class PostgresStore:
    """변경 하나를 트랜잭션 하나로 커밋한다. 변경 수집 쪽에 한 건씩 보이게 하기 위해서다."""

    def __init__(self, settings: DatabaseSettings) -> None:
        self._connection: psycopg.Connection[Any] = psycopg.connect(
            host=settings.host,
            port=settings.port,
            dbname=settings.name,
            user=settings.user,
            password=settings.password,
            # 서버 인증서를 CA와 이름으로 확인한다. 평문으로 떨어지지 않는다.
            sslmode="verify-full",
            sslrootcert=settings.ca_file,
            autocommit=True,
        )

    def apply(self, change: Change) -> None:
        build = {"insert": insert, "update": update, "delete": delete}[change.kind]
        statement, parameters = build(change.row)
        self._connection.execute(statement, parameters)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self._connection.close()
