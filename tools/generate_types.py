"""고정한 contracts 커밋의 Avro 스키마에서 Python 타입을 생성한다.

    uv run python tools/generate_types.py            # 생성물을 다시 쓴다
    uv run python tools/generate_types.py --check    # 생성물이 최신인지 확인만 한다

contracts 레포는 옆 폴더(../contracts)나 CONTRACTS_DIR에서 찾는다.
"""

import json
import os
import subprocess
import sys
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "src/tidelake_loadgen/behavior/contract.py"
SOURCES_TARGET = ROOT / "src/tidelake_loadgen/commerce/contract.py"
TOPIC = "commerce.behavior.v1"
# ruff.toml의 줄 길이. 생성물도 ruff format 검사를 통과해야 한다.
LINE_LENGTH = 100
# tables.toml에 version이 없는 테이블의 버전 컬럼(contracts의 규칙, ENRICHOPS-R1).
DEFAULT_VERSION = "event_count"
PRIMITIVES = {"string": "str", "int": "int", "long": "int", "boolean": "bool", "double": "float"}


def python_type(avro: Any, literals: dict[str, list[str]]) -> str:
    """Avro 타입을 Python 타입 표기로 바꾼다. enum은 이름을 Literal 별칭으로 모은다."""
    if isinstance(avro, str):
        return PRIMITIVES[avro]
    if isinstance(avro, list):
        # null은 끝에 둔다(`str | None`).
        parts = [python_type(part, literals) for part in avro if part != "null"]
        return " | ".join([*parts, "None"] if "null" in avro else parts)
    if avro["type"] == "enum":
        literals[avro["name"]] = list(avro["symbols"])
        return str(avro["name"])
    return python_type(avro["type"], literals)


def record_class(schema: dict[str, Any], literals: dict[str, list[str]]) -> list[str]:
    """레코드 하나를 TypedDict로 옮긴다. 필드 순서는 스키마와 같다."""
    fields = [(field["name"], python_type(field["type"], literals)) for field in schema["fields"]]
    return [f"class {schema['name']}(TypedDict):"] + [
        f"    {name}: {annotation}" for name, annotation in fields
    ]


def render(
    schema_text: str,
    topic: str,
    key_field: str,
    commit: str,
    tables: Sequence[tuple[str, str, Sequence[str]]] = (),
    versions: Mapping[str, str] | None = None,
) -> str:
    """토픽의 이벤트 타입과, 테이블(이름, 스키마, 키 필드)마다 행의 타입을 만든다.

    versions는 테이블 이름 → 버전 컬럼이다. 적지 않은 테이블은 event_count다(ENRICHOPS-R1).
    """
    schema = json.loads(schema_text)
    literals: dict[str, list[str]] = {}
    event_class = record_class(schema, literals)
    table_classes = [record_class(json.loads(text), literals) for _, text, _ in tables]
    lines = [
        f'"""contracts {commit}의 {schema["name"]}에서 생성했다. 직접 고치지 않는다.',
        "",
        "다시 만들기: uv run python tools/generate_types.py",
        '"""',
        "",
        "from typing import Final, Literal, TypedDict",
        "",
        f'TOPIC: Final = "{topic}"',
        f'KEY_FIELD: Final = "{key_field}"',
        f'SUBJECT: Final = "{topic}-value"',
        "",
    ]
    for name, symbols in literals.items():
        joined = ", ".join(f'"{symbol}"' for symbol in symbols)
        lines += [f"{name} = Literal[{joined}]", ""]
    lines += ["", *event_class]
    for table_class in table_classes:
        lines += ["", "", *table_class]
    if tables:
        lines += [
            "",
            "",
            "# 테이블 이름 → 한 행을 가리키는 키 필드(tables.toml).",
            "TABLE_KEYS: Final = {",
        ]
        for name, _, keys in tables:
            joined = ", ".join(f'"{key}"' for key in keys)
            # 키가 하나면 튜플이 되게 쉼표를 붙인다.
            lines.append(f'    "{name}": ({joined}{"," if len(keys) == 1 else ""}),')
        lines.append("}")
        lines += _versions(tables, versions or {})
    return "\n".join(lines) + "\n"


def _versions(
    tables: Sequence[tuple[str, str, Sequence[str]]], versions: Mapping[str, str]
) -> list[str]:
    """테이블마다 ClickHouse 사본이 키마다 남길 행을 가리는 컬럼(tables.toml의 version)."""
    lines = [
        "",
        "# 테이블 이름 → 버전 컬럼(tables.toml의 version, 없으면 event_count).",
        "TABLE_VERSIONS: Final = {",
    ]
    lines += [f'    "{name}": "{versions.get(name, DEFAULT_VERSION)}",' for name, _, _ in tables]
    return [*lines, "}"]


def _tuple_entry(name: str, items: Sequence[str]) -> list[str]:
    """딕셔너리의 `"이름": (값, ...)` 항목.

    한 줄이 줄 길이를 넘으면 ruff format처럼 한 값에 한 줄을 쓴다.
    """
    joined = ", ".join(f'"{item}"' for item in items)
    line = f'    "{name}": ({joined}{"," if len(items) == 1 else ""}),'
    if len(line) <= LINE_LENGTH:
        return [line]
    return [f'    "{name}": (', *(f'        "{item}",' for item in items), "    ),"]


def render_sources(sources: Sequence[tuple[str, str, str, Sequence[str]]], commit: str) -> str:
    """원천 테이블(이름, 토픽, 변경 레코드 스키마, 컬럼)마다 레코드의 타입, 토픽, 컬럼을 만든다."""
    literals: dict[str, list[str]] = {}
    classes = [record_class(json.loads(text), literals) for _, _, text, _ in sources]
    lines = [
        f'"""contracts {commit}의 sources.toml과 변경 레코드에서 생성했다. 직접 고치지 않는다.',
        "",
        "다시 만들기: uv run python tools/generate_types.py",
        '"""',
        "",
        f"from typing import Final, {'Literal, ' if literals else ''}TypedDict",
        "",
    ]
    for name, symbols in literals.items():
        joined = ", ".join(f'"{symbol}"' for symbol in symbols)
        lines += [f"{name} = Literal[{joined}]", ""]
    for record in classes:
        lines += ["", *record, ""]
    lines += ["", "# 원천 테이블 → 그 변경을 싣는 토픽(sources.toml).", "CHANGE_TOPICS: Final = {"]
    lines += [f'    "{name}": "{topic}",' for name, topic, _, _ in sources]
    lines += [
        "}",
        "",
        "# 원천 테이블 → 계약의 컬럼(테이블의 컬럼 순서).",
        "SOURCE_COLUMNS: Final = {",
    ]
    for name, _, _, columns in sources:
        lines += _tuple_entry(name, columns)
    lines.append("}")
    return "\n".join(lines) + "\n"


def contract_file(contracts: Path, commit: str, path: str) -> str:
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", str(contracts), "show", f"{commit}:{path}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return shown.stdout


def generate(root: Path, contracts: Path) -> str:
    commit = tomllib.loads((root / "contracts.lock").read_text(encoding="utf-8"))["commit"]
    topic = tomllib.loads(contract_file(contracts, commit, "topics.toml"))["topics"][TOPIC]
    schema = contract_file(contracts, commit, topic["schema"])
    listed = tomllib.loads(contract_file(contracts, commit, "tables.toml"))["tables"]
    tables = [
        (name, contract_file(contracts, commit, meta["schema"]), meta["key"])
        for name, meta in listed.items()
    ]
    versions = {name: meta["version"] for name, meta in listed.items() if "version" in meta}
    return render(schema, TOPIC, topic["key"], commit[:12], tables, versions)


def generate_sources(root: Path, contracts: Path) -> str:
    commit = tomllib.loads((root / "contracts.lock").read_text(encoding="utf-8"))["commit"]
    topics = tomllib.loads(contract_file(contracts, commit, "topics.toml"))["topics"]
    listed = tomllib.loads(contract_file(contracts, commit, "sources.toml"))["sources"]
    sources = [
        (
            # 이름은 <DB>.<스키마>.<테이블>이다. 한 DB의 public 스키마만 다루어 테이블 이름만 쓴다.
            name.rsplit(".", 1)[-1],
            meta["topic"],
            contract_file(contracts, commit, topics[meta["topic"]]["schema"]),
            [column["name"] for column in meta["columns"]],
        )
        for name, meta in listed.items()
    ]
    return render_sources(sources, commit[:12])


def main(argv: list[str]) -> int:
    contracts = Path(os.environ.get("CONTRACTS_DIR", ROOT.parent / "contracts"))
    outputs = [
        (TARGET, generate(ROOT, contracts)),
        (SOURCES_TARGET, generate_sources(ROOT, contracts)),
    ]
    if "--check" in argv:
        if any(target.read_text(encoding="utf-8") != text for target, text in outputs):
            print(
                "생성한 타입이 계약과 다르다. tools/generate_types.py를 다시 돌린다.",
                file=sys.stderr,
            )
            return 1
        return 0
    for target, text in outputs:
        target.write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
