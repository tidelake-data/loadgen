---
spec: 015   # 메인 레포 docs/changes/015-cdc-robustness/spec.md
repo: loadgen
---

# 015 작업 목록 (loadgen)

이 파일은 작업하는 레포의 `docs/changes/NNN-<slug>/tasks.md`에 둔다. 작업 목록과 상태만 적는다.
작업 하나는 요구사항 하나의 TDD 사이클(실패하는 테스트 → 구현 → 정리)이다.
결정과 이유는 design이나 ADR에, 벗어난 점과 발견한 문제는 PR 본문에, 후속 작업은 이슈나 메인 `docs/STATUS.md`에 쓴다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | CDCOPS-R3 | `tests/tools/test_generate_types.py::test_cdcops_r3_render_sources_adds_change_types_topics_and_columns`, `::test_cdcops_r3_generated_source_contract_has_the_three_tables` | 완료 |
| T2 | CDCOPS-R11 | `tests/commerce/test_changes.py::test_cdcops_r11_command_paces_changes_without_changing_them`, `::test_cdcops_r11_command_refuses_a_rate_that_is_not_positive` | 완료 |
| T3 | CDCOPS-R3 | `tests/commerce/test_faults.py::test_cdcops_r3_same_seed_and_count_make_the_same_bytes_and_file` 외 `test_cdcops_r3_*` 12건 | 완료 |
| T4 | CDCOPS-R6 | `tests/commerce/test_schema.py::test_cdcops_r6_add_puts_a_column_outside_the_contract_with_the_migrator_account` 외 `test_cdcops_r6_*` 4건 | 완료 |
| T5 | CDCOPS-R5, R6 | 메인 레포 e2e(`test_cdc_faults.py`, `test_cdc_schema_change.py`)에서 실제 클러스터로 `faults_io.py`, `io.py`의 컬럼 변경을 확인 | 대기 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
