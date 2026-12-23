# 012 CDC 한 줄 관통: loadgen 작업

spec과 design은 메인 레포 `docs/changes/012-cdc-walking-skeleton/`에 있다.

| # | 작업 | 요구사항 | 통과할 테스트 | 상태 |
| --- | --- | --- | --- | --- |
| 1 | 상품 변경 생성(시드, 비율)과 적용, 명령 `python -m tidelake_loadgen.products` | CDC-R9 | `tests/products/test_changes.py` | 완료 |
| 2 | PostgreSQL 어댑터(`psycopg`) | CDC-R9 | 메인 레포 `e2e/test_cdc_pipeline.py` | 코드 완료, 클러스터 검사 대기 |
