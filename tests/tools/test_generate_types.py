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
    target = tmp_path / "contract.py"
    monkeypatch.setattr(generate_types, "TARGET", target)

    assert generate_types.main([]) == 0

    assert target.read_text(encoding="utf-8") == committed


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
    """[INGEST-R19] 고정한 계약(0.3.0)에서 만든 생성물에 gold 테이블 셋의 키가 있다."""
    from tidelake_loadgen.behavior import contract

    assert contract.TABLE_KEYS == {
        "gold.behavior_counts_1m": ("window_start", "event_type", "platform"),
        "gold.product_activity_1m": ("window_start", "product_id"),
        "gold.session_funnel": ("session_id",),
    }
