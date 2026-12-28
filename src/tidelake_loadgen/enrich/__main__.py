"""진입점. 이벤트 파일과 원천 변경 이력에서 gold.category_activity_1m의 기대 행을
계산한다(ENRICHOPS-R7).

    uv run python -m tidelake_loadgen.enrich --events-file events.jsonl \
        --history-file history.jsonl --expect-file expected.json

`--events-file`(행동 이벤트 명령이 쓴 silver 이벤트)과 `--history-file`(원천 변경 명령이 쓴 이력)은
여러 번 줄 수 있다. 이력은 준 순서가 적용 순서다. 결과는 표준 출력에 한 줄(`rows=<행 수>`)로 낸다.
형식이 틀린 줄이 있으면 기대 파일을 쓰지 않고 종료 코드 1로 끝난다.
"""

import argparse
import logging
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

from tidelake_loadgen.enrich.expect import expected_rows, to_json
from tidelake_loadgen.enrich.parse import parse_event
from tidelake_loadgen.history import from_line

log = logging.getLogger("tidelake_loadgen.enrich")


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="tidelake_loadgen.enrich", description=__doc__)
    parser.add_argument(
        "--events-file",
        type=Path,
        action="append",
        default=[],
        help="silver에 있어야 할 이벤트 파일(행동 이벤트 명령의 --events-file). 여러 번 줄 수 있다",
    )
    parser.add_argument(
        "--history-file",
        type=Path,
        action="append",
        required=True,
        help="원천 변경 이력 파일(원천 변경 명령의 --history-file). 적용 순서대로 여러 번 준다",
    )
    parser.add_argument("--expect-file", type=Path, required=True, help="기대 행을 쓸 JSON 파일")
    return parser.parse_args(argv)


def read_lines[Item](paths: list[Path], read: Callable[[str], Item]) -> Iterator[Item]:
    """파일들의 빈 줄이 아닌 줄을 차례로 읽는다. 틀린 줄은 파일 이름과 줄 번호를 붙여 알린다."""
    for path in paths:
        lines = path.read_text(encoding="utf-8").splitlines()
        for number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                yield read(line)
            except ValueError as error:
                raise ValueError(f"{path}:{number}: {error}") from error


def main(argv: list[str]) -> int:
    args = parse(argv)
    try:
        events = list(read_lines(args.events_file, parse_event))
        history = list(read_lines(args.history_file, from_line))
        rows = expected_rows(events, history)
    except ValueError as error:
        log.error("기대 행을 만들지 않았다: %s", error)
        sys.stdout.write("rows=0\n")
        return 1
    args.expect_file.write_text(to_json(rows), encoding="utf-8")
    sys.stdout.write(f"rows={len(rows)}\n")
    return 0


def run() -> int:  # pragma: no cover  # 실제 파일과 인자를 잇는 조립이다. e2e가 부른다
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return main(sys.argv[1:])


if __name__ == "__main__":  # pragma: no cover
    sys.exit(run())
