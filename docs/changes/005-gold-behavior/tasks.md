---
spec: 005   # 메인 레포 docs/changes/005-gold-behavior/spec.md
repo: loadgen
---

# 005 작업 목록 (loadgen)

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | INGEST-R17 | `tests/behavior/test_faults.py::test_ingest_r17_*`(쏠림 비율 50%로 1,000건이면 500건의 `product_id`가 같다. 비율 0이면 004와 같은 열) | 대기 |
| T2 | INGEST-R18 | `tests/behavior/test_faults.py::test_ingest_r18_*`(늦은 이벤트 비율 5%면 50건의 `occurred_at`이 기준 시각보다 10분에서 30분 과거이고 판정은 유효다) | 대기 |
| T3 | INGEST-R19 | `tests/behavior/test_expect.py::test_ingest_r19_*`(기대 결과에 gold 세 테이블의 키별 값이 있고, 건수 합이 silver의 `event_id` 수와 같다. 시드와 비율이 같으면 파일이 같다) | 대기 |

T3 전에 `contracts.lock`을 0.3.0의 커밋으로 올린다(`contracts`의 005 작업이 머지된 뒤). gold 기대 값의 필드 이름은 그 스키마를 따른다.

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다(`CLAUDE.md`의 명령 예시와 `.env.example` 포함)
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
