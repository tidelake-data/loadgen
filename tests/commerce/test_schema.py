"""원천 테이블에 계약에 없는 컬럼을 더하고 지우는 명령(CDCOPS-R6)을 검증한다.

원천 DB는 받은 변경을 적어 두는 가짜 편집기로 대신한다.
"""

from typing import Any

import pytest

from tidelake_loadgen.commerce.model import ColumnChange
from tidelake_loadgen.commerce.schema import main

ENV = {
    "COMMERCE_DB_HOST": "localhost",
    "COMMERCE_DB_PORT": "5433",
    "COMMERCE_DB_NAME": "commerce",
    "COMMERCE_DB_USER": "loadgen",
    "COMMERCE_DB_PASSWORD": "secret",
    "COMMERCE_DB_MIGRATOR_USER": "migrator",
    "COMMERCE_DB_MIGRATOR_PASSWORD": "migrator-secret",
    "COMMERCE_DB_CA_FILE": "/ca.crt",
}


class FakeEditor:
    def __init__(self) -> None:
        self.altered: list[ColumnChange] = []
        self.settings: Any = None

    def alter(self, change: ColumnChange) -> None:
        self.altered.append(change)


def run(argv: list[str], editor: FakeEditor) -> int:
    def open_editor(settings: Any) -> FakeEditor:
        editor.settings = settings
        return editor

    return main(argv, ENV, open_editor)


def test_cdcops_r6_add_puts_a_column_outside_the_contract_with_the_migrator_account(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """[CDCOPS-R6] `add`는 `migrator` 계정으로 붙어 계약에 없는 컬럼 하나를 더한다."""
    editor = FakeEditor()

    code = run(["add", "--table", "products", "--column", "note"], editor)

    assert code == 0
    assert editor.altered == [ColumnChange(action="add", table="products", column="note")]
    assert editor.settings.user == "migrator"
    assert editor.settings.password == ENV["COMMERCE_DB_MIGRATOR_PASSWORD"]
    assert capsys.readouterr().out.strip() == "products add column=note"


def test_cdcops_r6_drop_removes_the_column() -> None:
    """[CDCOPS-R6] `drop`은 그 컬럼을 지운다."""
    editor = FakeEditor()

    code = run(["drop", "--table", "orders", "--column", "extra_1"], editor)

    assert code == 0
    assert editor.altered == [ColumnChange(action="drop", table="orders", column="extra_1")]


@pytest.mark.parametrize("action", ["add", "drop"])
@pytest.mark.parametrize("column", ["price", "updated_at", "product_id"])
def test_cdcops_r6_contract_columns_are_refused_without_connecting(
    action: str, column: str
) -> None:
    """[CDCOPS-R6] 계약의 컬럼은 더하거나 지우지 않는다. 그것은 계약 변경의 절차를 거친다."""
    editor = FakeEditor()

    code = run([action, "--table", "products", "--column", column], editor)

    assert code == 1
    assert editor.altered == []
    assert editor.settings is None


@pytest.mark.parametrize("column", ["Note", "note;drop", "1note", "", "n" * 64])
def test_cdcops_r6_column_names_must_be_plain_lowercase_identifiers(column: str) -> None:
    """[CDCOPS-R6] 컬럼 이름은 소문자로 시작하는 63자 이하의 이름만 받는다."""
    editor = FakeEditor()

    assert run(["add", "--table", "products", "--column", column], editor) == 1
    assert editor.altered == []


def test_cdcops_r6_unknown_table_is_refused() -> None:
    """[CDCOPS-R6] 원천 테이블 셋이 아닌 테이블은 인자 단계에서 거부한다."""
    with pytest.raises(SystemExit):
        run(["add", "--table", "payments", "--column", "note"], FakeEditor())
