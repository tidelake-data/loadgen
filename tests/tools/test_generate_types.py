"""계약에서 생성한 타입이 고정한 커밋과 맞는지, 생성 도구가 타입을 제대로 옮기는지 본다."""

import json
from pathlib import Path

import generate_types
import pytest

SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "Sample",
        "fields": [
            {"name": "id", "type": {"type": "string", "logicalType": "uuid"}},
            {"name": "at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "note", "type": ["null", "string"], "default": None},
            {"name": "kind", "type": {"type": "enum", "name": "Kind", "symbols": ["A", "B"]}},
        ],
    }
)


def test_generated_contract_matches_the_pinned_commit() -> None:
    """커밋된 생성물이 contracts.lock의 스키마에서 다시 만든 것과 같다."""
    assert generate_types.main(["--check"]) == 0


def test_check_fails_when_the_generated_file_is_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stale = tmp_path / "contract.py"
    stale.write_text("# 옛 생성물\n", encoding="utf-8")
    monkeypatch.setattr(generate_types, "TARGET", stale)

    assert generate_types.main(["--check"]) == 1
    assert "다시 돌린다" in capsys.readouterr().err


def test_main_rewrites_the_generated_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    committed = generate_types.TARGET.read_text(encoding="utf-8")
    committed_sources = generate_types.SOURCES_TARGET.read_text(encoding="utf-8")
    target = tmp_path / "contract.py"
    sources_target = tmp_path / "commerce_contract.py"
    monkeypatch.setattr(generate_types, "TARGET", target)
    monkeypatch.setattr(generate_types, "SOURCES_TARGET", sources_target)

    assert generate_types.main([]) == 0

    assert target.read_text(encoding="utf-8") == committed
    assert sources_target.read_text(encoding="utf-8") == committed_sources


def test_check_fails_when_the_generated_source_contract_is_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """원천 테이블의 생성물만 낡아도 확인이 실패한다."""
    stale = tmp_path / "commerce_contract.py"
    stale.write_text("# 옛 생성물\n", encoding="utf-8")
    monkeypatch.setattr(generate_types, "SOURCES_TARGET", stale)

    assert generate_types.main(["--check"]) == 1


CHANGE_SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "SampleChange",
        "fields": [
            {"name": "sample_id", "type": "string"},
            {"name": "price", "type": "long"},
            {"name": "op", "type": ["null", "string"], "default": None},
            {"name": "source_lsn", "type": ["null", "long"], "default": None},
        ],
    }
)


def test_cdcops_r3_render_sources_adds_change_types_topics_and_columns() -> None:
    """[CDCOPS-R3] 원천 테이블마다 변경 레코드의 타입, 토픽, 계약의 컬럼이 생성물에 들어간다."""
    sources = [("samples", "commerce.cdc.samples.v1", CHANGE_SCHEMA, ["sample_id", "price"])]

    rendered = generate_types.render_sources(sources, "abc123")

    assert "class SampleChange(TypedDict):" in rendered
    assert "    price: int" in rendered
    assert "    op: str | None" in rendered
    assert '    "samples": "commerce.cdc.samples.v1",' in rendered
    assert '    "samples": ("sample_id", "price"),' in rendered
    compile(rendered, "contract.py", "exec")


def test_cdcops_r3_generated_source_contract_has_the_three_tables() -> None:
    """[CDCOPS-R3] 고정한 계약(0.7.0)에서 만든 생성물에 원천 테이블 셋의 토픽과 컬럼이 있다."""
    from tidelake_loadgen.commerce import contract

    assert contract.CHANGE_TOPICS == {
        "products": "commerce.cdc.products.v1",
        "customers": "commerce.cdc.customers.v1",
        "orders": "commerce.cdc.orders.v1",
    }
    assert contract.SOURCE_COLUMNS["customers"] == (
        "customer_id",
        "grade",
        "region",
        "status",
        "updated_at",
    )


def test_render_maps_avro_types_to_python() -> None:
    rendered = generate_types.render(SCHEMA, "sample.v1", "id", "abc123")

    assert 'TOPIC: Final = "sample.v1"' in rendered
    assert 'SUBJECT: Final = "sample.v1-value"' in rendered
    assert 'Kind = Literal["A", "B"]' in rendered
    assert "    id: str" in rendered
    assert "    at: int" in rendered
    assert "    note: str | None" in rendered
    assert "    kind: Kind" in rendered


TABLE_SCHEMA = json.dumps(
    {
        "type": "record",
        "name": "SampleCount",
        "fields": [
            {"name": "window_start", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "kind", "type": "string"},
            {"name": "event_count", "type": "long"},
            {
                "name": "first_at",
                "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}],
                "default": None,
            },
        ],
    }
)


def test_ingest_r19_render_adds_a_type_and_keys_for_every_table() -> None:
    """[INGEST-R19] 테이블마다 행의 타입과 키 필드가 생성물에 들어간다."""
    tables = [("gold.sample_counts", TABLE_SCHEMA, ["window_start", "kind"])]

    rendered = generate_types.render(SCHEMA, "sample.v1", "id", "abc123", tables)

    assert "class SampleCount(TypedDict):" in rendered
    assert "    window_start: int" in rendered
    assert "    event_count: int" in rendered
    assert "    first_at: int | None" in rendered
    assert '"gold.sample_counts": ("window_start", "kind"),' in rendered
    compile(rendered, "contract.py", "exec")


def test_ingest_r19_generated_contract_has_the_three_gold_tables() -> None:
    """[INGEST-R19] 고정한 계약(0.7.0)에서 만든 생성물에 gold 테이블 셋의 키가 있다."""
    from tidelake_loadgen.behavior import contract

    assert {
        "gold.behavior_counts_1m": ("window_start", "event_type", "platform"),
        "gold.product_activity_1m": ("window_start", "product_id"),
        "gold.session_funnel": ("session_id",),
    }.items() <= contract.TABLE_KEYS.items()


def test_enrichops_r7_render_adds_the_version_column_of_every_table() -> None:
    """[ENRICHOPS-R7] 테이블마다 버전 컬럼이 생성물에 들어간다. 적지 않은 테이블은 event_count다."""
    tables = [
        ("gold.sample_counts", TABLE_SCHEMA, ["window_start", "kind"]),
        ("gold.sample_sums", TABLE_SCHEMA, ["window_start"]),
    ]

    rendered = generate_types.render(
        SCHEMA, "sample.v1", "id", "abc123", tables, {"gold.sample_sums": "first_at"}
    )

    assert "TABLE_VERSIONS: Final = {" in rendered
    assert '    "gold.sample_counts": "event_count",' in rendered
    assert '    "gold.sample_sums": "first_at",' in rendered
    compile(rendered, "contract.py", "exec")


def test_enrichops_r7_generated_contract_has_category_activity_and_its_version() -> None:
    """[ENRICHOPS-R7] 계약 0.7.0의 생성물에 gold.category_activity_1m의 행, 키, 버전이 있다."""
    from tidelake_loadgen.behavior import contract

    assert contract.TABLE_KEYS["gold.category_activity_1m"] == ("window_start", "category")
    assert contract.TABLE_VERSIONS["gold.category_activity_1m"] == "emitted_at"
    assert contract.TABLE_VERSIONS["gold.session_funnel"] == "event_count"
    assert list(contract.CategoryActivity1m.__annotations__) == [
        "window_start",
        "category",
        "view_count",
        "click_count",
        "add_to_cart_count",
        "add_amount",
        "event_count",
        "order_count",
        "order_amount",
        "emitted_at",
    ]
