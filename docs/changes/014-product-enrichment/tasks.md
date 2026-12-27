---
spec: 014   # 메인 레포 docs/changes/014-product-enrichment/spec.md
repo: loadgen
---

# 014 작업 목록 (loadgen)

이 파일은 작업하는 레포의 `docs/changes/NNN-<slug>/tasks.md`에 둔다. 작업 목록과 상태만 적는다.
작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | ENRICH-R16 | `tests/tools/test_generate_types.py::test_enrich_r16_render_adds_the_version_column_of_every_table`, `::test_enrich_r16_generated_contract_has_category_activity_and_its_version` | 완료 |
| T2 | ENRICH-R17 | `tests/commerce/test_changes.py::test_enrich_r17_product_updates_also_change_the_category` | 완료 |
| T3 | ENRICH-R14 | `tests/commerce/test_history.py`의 `test_enrich_r14_*` 9건 | 완료 |
| T4 | ENRICH-R15 | `tests/behavior/test_products.py`의 `test_enrich_r15_*` 6건 | 완료 |
| T5 | ENRICH-R16 | `tests/enrich/test_expect.py`의 `test_enrich_r16_*` 13건 | 완료 |
| T6 | ENRICH-R16 | `tests/enrich/test_command.py`, `tests/enrich/test_parse.py`의 `test_enrich_r16_*` | 완료 |
| T7 | ENRICH-R14, R17 | 메인 레포 e2e(`e2e/test_enrich_pipeline.py`)에서 실제 원천 DB로 `commerce/io.py`의 `RETURNING` 시각과 기대 행 일치를 확인 | 대기 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
