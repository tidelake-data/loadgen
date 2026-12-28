"""원천 DB(PostgreSQL)에 붙는 어댑터. 판정 로직을 두지 않는다. 실제 클러스터에서 e2e가 검증한다."""

from types import TracebackType
from typing import Any, Self

import psycopg
from psycopg import sql

from tidelake_loadgen.commerce.apply import stamp
from tidelake_loadgen.commerce.model import (
    INSERT_TIME_COLUMNS,
    KEY_COLUMN,
    RETURNED_TIME_COLUMNS,
    UPDATE_TIME_COLUMN,
    Change,
    ColumnChange,
    Row,
    Stamp,
)
from tidelake_loadgen.config import DatabaseSettings

NOW = sql.SQL("now()")
COMMA = sql.SQL(", ")


def _table(row: Row) -> sql.Composed:
    return sql.SQL("public.{}").format(sql.Identifier(row.table))


def _returning(row: Row) -> sql.Composed:
    """DB가 정한 시각을 돌려받는다. 이력 파일이 그 값을 남긴다(ENRICHOPS-R5)."""
    return sql.SQL(" RETURNING {}").format(
        COMMA.join(sql.Identifier(name) for name in RETURNED_TIME_COLUMNS[row.table])
    )


def insert(row: Row) -> tuple[sql.Composed, tuple[object, ...]]:
    names = [KEY_COLUMN[row.table], *(name for name, _ in row.values)]
    times = INSERT_TIME_COLUMNS[row.table]
    statement = sql.SQL("INSERT INTO {} ({}) VALUES ({}){}").format(
        _table(row),
        COMMA.join(sql.Identifier(name) for name in (*names, *times)),
        COMMA.join([*(sql.Placeholder() for _ in names), *(NOW for _ in times)]),
        _returning(row),
    )
    return statement, (row.key, *(value for _, value in row.values))


def update(row: Row) -> tuple[sql.Composed, tuple[object, ...]]:
    assignments = [
        *(sql.SQL("{} = %s").format(sql.Identifier(name)) for name, _ in row.values),
        sql.SQL("{} = now()").format(sql.Identifier(UPDATE_TIME_COLUMN)),
    ]
    statement = sql.SQL("UPDATE {} SET {} WHERE {} = %s{}").format(
        _table(row),
        COMMA.join(assignments),
        sql.Identifier(KEY_COLUMN[row.table]),
        _returning(row),
    )
    return statement, (*(value for _, value in row.values), row.key)


def delete(row: Row) -> tuple[sql.Composed, tuple[object, ...]]:
    statement = sql.SQL("DELETE FROM {} WHERE {} = %s").format(
        _table(row), sql.Identifier(KEY_COLUMN[row.table])
    )
    return statement, (row.key,)


def alter(change: ColumnChange) -> sql.Composed:
    """컬럼 추가는 text, null 허용으로 고정한다(design 015). 이름은 schema.py가 확인해 넘긴다."""
    table = sql.SQL("public.{}").format(sql.Identifier(change.table))
    column = sql.Identifier(change.column)
    if change.action == "add":
        return sql.SQL("ALTER TABLE {} ADD COLUMN {} text").format(table, column)
    return sql.SQL("ALTER TABLE {} DROP COLUMN {}").format(table, column)


def _connect(settings: DatabaseSettings) -> "psycopg.Connection[Any]":
    return psycopg.connect(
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


class PostgresSchemaEditor:
    """테이블 정의를 바꾼다(CDCOPS-R6). `migrator` 계정으로 붙는다."""

    def __init__(self, settings: DatabaseSettings) -> None:
        self._settings = settings

    def alter(self, change: ColumnChange) -> None:
        with _connect(self._settings) as connection:
            connection.execute(alter(change))


class PostgresStore:
    """변경 하나를 트랜잭션 하나로 커밋한다. 변경 수집 쪽에 한 건씩 보이게 하기 위해서다."""

    def __init__(self, settings: DatabaseSettings) -> None:
        self._connection: psycopg.Connection[Any] = _connect(settings)

    def apply(self, change: Change) -> Stamp:
        build = {"insert": insert, "update": update, "delete": delete}[change.kind]
        statement, parameters = build(change.row)
        cursor = self._connection.execute(statement, parameters)
        if change.kind == "delete":
            return Stamp()
        returned = cursor.fetchone()
        if returned is None:
            raise LookupError(f"{change.row.table} {change.row.key}에 {change.kind}할 행이 없다")
        return stamp(RETURNED_TIME_COLUMNS[change.row.table], returned)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self._connection.close()
