"""원천 DB(PostgreSQL)에 붙는 어댑터. 판정 로직을 두지 않는다. 실제 클러스터에서 e2e가 검증한다."""

from types import TracebackType
from typing import Any, Self

import psycopg

from tidelake_loadgen.config import DatabaseSettings
from tidelake_loadgen.products.model import Change

INSERT = (
    "INSERT INTO public.products (product_id, name, category, price, status, updated_at) "
    "VALUES (%s, %s, %s, %s, %s, now())"
)
UPDATE = (
    "UPDATE public.products SET name = %s, category = %s, price = %s, status = %s, "
    "updated_at = now() WHERE product_id = %s"
)
REMOVE = "DELETE FROM public.products WHERE product_id = %s"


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
        product = change.product
        if change.kind == "insert":
            self._connection.execute(
                INSERT,
                (product.product_id, product.name, product.category, product.price, product.status),
            )
        elif change.kind == "update":
            self._connection.execute(
                UPDATE,
                (product.name, product.category, product.price, product.status, product.product_id),
            )
        else:
            self._connection.execute(REMOVE, (product.product_id,))

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self._connection.close()
