"""결함 주입과 기대 결과의 검증(INGEST-R13~R16). 입출력 없이 돈다."""

import collections
import itertools
import json

import pytest

from tidelake_loadgen.behavior import (
    DUPLICATE,
    FUTURE_TIMESTAMP,
    HOT_PRODUCT,
    INVALID_QUANTITY,
    LATE,
    MISSING_PRODUCT,
    UNDECODABLE,
    VALID,
    FaultPlanError,
    FaultRates,
    Message,
    Plan,
    UserBehaviorEvent,
    expect,
    generate,
    inject,
    to_json,
)

BASE = 1_797_292_800_000
HOUR_MS = 3_600_000
FUTURE_LIMIT_MS = 5 * 60_000
PRODUCT_EVENTS = {"CLICK", "ADD_TO_CART", "REMOVE_FROM_CART"}
CART_EVENTS = {"ADD_TO_CART", "REMOVE_FROM_CART"}
RULE_REASONS = [MISSING_PRODUCT, INVALID_QUANTITY, FUTURE_TIMESTAMP, LATE]


def events(count: int = 1000, seed: int = 7) -> list[UserBehaviorEvent]:
    return list(generate(Plan(seed=seed, count=count, base_time_ms=BASE)))


def mixed(rates: FaultRates, count: int = 1000, seed: int = 7) -> list[Message]:
    return inject(events(count, seed), rates, seed, BASE)


def sent_events(messages: list[Message]) -> list[UserBehaviorEvent]:
    return [message.event for message in messages if message.event is not None]


def test_ingest_r13_zero_rates_keep_the_original_sequence() -> None:
    """[INGEST-R13] 비율이 모두 0이면 만든 이벤트 열이 그대로 나간다."""
    original = events()

    messages = mixed(FaultRates())

    assert sent_events(messages) == original
    assert all(message.verdict == VALID for message in messages)
    assert all(message.key == message.event["user_id"] for message in messages if message.event)


def test_ingest_r13_resends_exactly_the_requested_share() -> None:
    """[INGEST-R13] 중복 비율 10%로 1,000건이면 다시 보낸 메시지가 정확히 100건이다."""
    messages = mixed(FaultRates(duplicate=0.1))

    resent = [message for message in messages if message.verdict == DUPLICATE]
    assert len(resent) == 100
    assert len(messages) == 1100


def test_ingest_r13_resent_message_equals_and_follows_its_original() -> None:
    """[INGEST-R13] 다시 보낸 메시지는 필드와 키가 원본과 같고 원본보다 뒤에 나간다."""
    messages = mixed(FaultRates(duplicate=0.1))

    first_seen: dict[str, tuple[int, Message]] = {}
    for position, message in enumerate(messages):
        assert message.event is not None
        event_id = message.event["event_id"]
        if message.verdict == DUPLICATE:
            original_position, original = first_seen[event_id]
            assert original_position < position
            assert original.verdict == VALID
            assert (message.event, message.key) == (original.event, original.key)
        else:
            assert event_id not in first_seen
            first_seen[event_id] = (position, message)


def test_ingest_r14_sends_the_requested_share_out_of_order() -> None:
    """[INGEST-R14] 순서 뒤바뀜 10%면 앞 메시지보다 발생 시각이 이른 메시지가 정확히 100건이다."""
    original = events()

    shuffled = sent_events(mixed(FaultRates(out_of_order=0.1)))

    earlier_than_previous = sum(
        1
        for before, after in itertools.pairwise(shuffled)
        if after["occurred_at"] < before["occurred_at"]
    )
    assert earlier_than_previous == 100
    assert sorted(e["event_id"] for e in shuffled) == sorted(e["event_id"] for e in original)
    assert shuffled != original


def test_ingest_r14_rejects_a_share_it_cannot_place() -> None:
    """[INGEST-R14] 자리가 모자랄 만큼 큰 순서 뒤바뀜 비율은 조용히 줄이지 않고 거부한다."""
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(out_of_order=0.9))


def test_ingest_r15_rule_violations_are_spread_evenly_over_reasons() -> None:
    """[INGEST-R15] 규칙 위반 4%로 1,000건이면 사유 넷이 10건씩이고 전체 건수는 그대로다."""
    messages = mixed(FaultRates(violation=0.04))

    counts = collections.Counter(message.verdict for message in messages)
    assert [counts[reason] for reason in RULE_REASONS] == [10, 10, 10, 10]
    assert len(messages) == 1000


def test_ingest_r15_each_violation_breaks_exactly_its_own_rule() -> None:
    """[INGEST-R15] 위반 이벤트는 표시된 사유의 규칙을 어기고, 그보다 앞선 규칙은 어기지 않는다."""
    messages = mixed(FaultRates(violation=0.2))

    for message in messages:
        event = message.event
        assert event is not None
        no_product = event["event_type"] in PRODUCT_EVENTS and event["product_id"] is None
        quantity = event["quantity"]
        bad_quantity = event["event_type"] in CART_EVENTS and (quantity is None or quantity < 1)
        future = event["occurred_at"] > BASE + HOUR_MS
        late = event["occurred_at"] < BASE - HOUR_MS
        broken = [
            reason
            for reason, hit in zip(
                RULE_REASONS, [no_product, bad_quantity, future, late], strict=True
            )
            if hit
        ]
        assert broken == ([] if message.verdict == VALID else [message.verdict])


def test_ingest_r15_normal_events_stay_far_from_the_time_limits() -> None:
    """[INGEST-R15] 결함을 넣지 않은 이벤트의 발생 시각은 기준 시각의 미래 허용 폭 안에 있다."""
    messages = mixed(FaultRates(violation=0.04, out_of_order=0.1, duplicate=0.05))

    for message in messages:
        if message.verdict in (VALID, DUPLICATE):
            assert message.event is not None
            assert BASE <= message.event["occurred_at"] < BASE + FUTURE_LIMIT_MS


def test_ingest_r15_undecodable_messages_replace_events_with_raw_bytes() -> None:
    """[INGEST-R15] 해독 불가 1%로 1,000건이면 10건이 이벤트 대신 Avro가 아닌 바이트로 나간다."""
    messages = mixed(FaultRates(undecodable=0.01))

    broken = [message for message in messages if message.verdict == UNDECODABLE]
    assert len(broken) == 10
    assert len(messages) == 1000
    assert all(message.event is None and message.raw for message in broken)
    assert all(message.raw is None for message in messages if message.verdict != UNDECODABLE)
    assert all(message.key.startswith("user-") for message in broken)


def test_ingest_r15_rejects_rates_outside_the_range() -> None:
    """[INGEST-R15] 0 미만이거나 합쳐서 전체를 넘는 비율은 거부한다."""
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(violation=-0.1))
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(violation=0.7, undecodable=0.4))
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(duplicate=1.5))


MINUTE_MS = 60_000


def test_ingest_r17_moves_the_requested_share_onto_one_product() -> None:
    """[INGEST-R17] 쏠림 비율 50%로 1,000건이면 정확히 500건의 product_id가 같은 상품이다."""
    messages = mixed(FaultRates(skew=0.5))

    hot = [e for e in sent_events(messages) if e["product_id"] == HOT_PRODUCT]
    assert len(hot) == 500
    assert len(messages) == 1000
    assert all(message.verdict == VALID for message in messages)


def test_ingest_r17_skew_changes_nothing_but_the_product() -> None:
    """[INGEST-R17] 몰린 이벤트는 product_id만 바뀌고 나머지 필드와 순서는 그대로다."""
    original = events()

    skewed = sent_events(mixed(FaultRates(skew=0.5)))

    for before, after in zip(original, skewed, strict=True):
        assert {**after, "product_id": before["product_id"]} == before
        assert after["product_id"] in (before["product_id"], HOT_PRODUCT)


def test_ingest_r17_skewed_events_stay_valid_next_to_other_faults() -> None:
    """[INGEST-R17] 다른 결함과 섞어도 몰린 500건은 모두 유효한 이벤트다."""
    messages = mixed(FaultRates(skew=0.5, violation=0.2, undecodable=0.1))

    hot_valid = [
        m
        for m in messages
        if m.verdict == VALID and m.event and m.event["product_id"] == HOT_PRODUCT
    ]
    assert len(hot_valid) == 500


def test_ingest_r17_rejects_a_share_it_cannot_place() -> None:
    """[INGEST-R17] 유효한 이벤트보다 많이 몰아야 하는 비율은 조용히 줄이지 않고 거부한다."""
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(skew=0.9, violation=0.2))
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(skew=1.0))


def test_ingest_r18_backdates_the_requested_share_within_the_window() -> None:
    """[INGEST-R18] 늦은 이벤트 5%로 1,000건이면 50건이 기준 시각보다 10~30분 과거다."""
    messages = mixed(FaultRates(late=0.05))

    past = [e for e in sent_events(messages) if e["occurred_at"] < BASE]
    assert len(past) == 50
    assert all(10 * MINUTE_MS <= BASE - e["occurred_at"] <= 30 * MINUTE_MS for e in past)
    assert len(messages) == 1000


def test_ingest_r18_late_events_are_valid_and_expected_in_silver() -> None:
    """[INGEST-R18] 늦은 이벤트는 판정 기간 안이라 유효하고, 모두 기대 결과의 silver에 있다."""
    messages = mixed(FaultRates(late=0.05, violation=0.04, duplicate=0.05))

    late = [m for m in messages if m.verdict == VALID and m.event and m.event["occurred_at"] < BASE]
    assert len(late) == 50
    silver = set(expect(messages).silver_event_ids)
    assert all(m.event is not None and m.event["event_id"] in silver for m in late)
    assert expect(messages).quarantined[LATE] == 10


def test_ingest_r18_late_changes_nothing_but_the_time() -> None:
    """[INGEST-R18] 늦은 이벤트는 occurred_at만 바뀌고 나머지 필드와 보내는 순서는 그대로다."""
    original = events()

    backdated = sent_events(mixed(FaultRates(late=0.05)))

    for before, after in zip(original, backdated, strict=True):
        assert {**after, "occurred_at": before["occurred_at"]} == before


def test_ingest_r18_rejects_rates_outside_the_range() -> None:
    """[INGEST-R18] 0 미만이거나 유효한 이벤트보다 많은 늦은 이벤트 비율은 거부한다."""
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(late=-0.1))
    with pytest.raises(FaultPlanError):
        mixed(FaultRates(late=0.9, violation=0.2))


def test_ingest_r17_r18_zero_rates_keep_the_004_sequence() -> None:
    """[INGEST-R17][INGEST-R18] 쏠림과 늦은 이벤트 비율이 0이면 004와 같은 메시지 열이 나온다."""
    old = FaultRates(duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001)
    new = FaultRates(
        duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001, skew=0.0, late=0.0
    )

    assert mixed(new) == mixed(old)
    assert not FaultRates().any
    assert FaultRates(skew=0.5).any
    assert FaultRates(late=0.05).any


def test_ingest_r17_r18_other_faults_land_on_the_same_messages() -> None:
    """[INGEST-R17][INGEST-R18] 쏠림과 늦은 이벤트를 켜도 다른 결함의 자리와 판정은 같다."""
    old = mixed(FaultRates(duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001))
    new = mixed(
        FaultRates(
            duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001, skew=0.5, late=0.05
        )
    )

    assert [(m.key, m.verdict) for m in new] == [(m.key, m.verdict) for m in old]


ALL = FaultRates(duplicate=0.05, out_of_order=0.1, violation=0.02, undecodable=0.001)


def test_ingest_r16_expected_counts_add_up_to_the_messages_sent() -> None:
    """[INGEST-R16] 고유 유효 event_id 수 + 사유별 격리 건수 + 중복 건수 = 보낸 메시지 수."""
    messages = mixed(ALL, count=10_000)

    expected = expect(messages)

    assert expected.sent == len(messages) == 10_500
    assert expected.duplicates == 500
    assert expected.quarantined == {
        UNDECODABLE: 10,
        MISSING_PRODUCT: 50,
        INVALID_QUANTITY: 50,
        FUTURE_TIMESTAMP: 50,
        LATE: 50,
    }
    assert len(set(expected.silver_event_ids)) == len(expected.silver_event_ids) == 9_790
    total = len(expected.silver_event_ids) + sum(expected.quarantined.values())
    assert total + expected.duplicates == expected.sent


def test_ingest_r16_expected_silver_ids_are_the_valid_events() -> None:
    """[INGEST-R16] silver에 있어야 할 event_id는 유효한 메시지의 것이고 격리된 것은 없다."""
    messages = mixed(ALL)

    expected = expect(messages)

    valid = {m.event["event_id"] for m in messages if m.event and m.verdict == VALID}
    rejected = {
        m.event["event_id"] for m in messages if m.event and m.verdict not in (VALID, DUPLICATE)
    }
    assert set(expected.silver_event_ids) == valid
    assert valid.isdisjoint(rejected)


def test_ingest_r16_same_seed_and_rates_give_the_same_file() -> None:
    """[INGEST-R16] 시드와 비율이 같으면 기대 결과 파일이 같고, 시드가 다르면 다르다."""
    first = to_json(expect(mixed(ALL, seed=3)))
    again = to_json(expect(mixed(ALL, seed=3)))
    other = to_json(expect(mixed(ALL, seed=4)))

    assert first == again
    assert first != other
    loaded = json.loads(first)
    assert set(loaded) == {"sent", "silver_event_ids", "quarantined", "duplicates", "gold"}
    assert list(loaded) == sorted(loaded)
    assert list(loaded["quarantined"]) == sorted(loaded["quarantined"])
    assert loaded["silver_event_ids"] == sorted(loaded["silver_event_ids"])


def test_ingest_r16_expected_result_does_not_depend_on_base_time() -> None:
    """[INGEST-R16] 기준 시각(보내는 때)이 달라도 silver와 격리의 기대 결과는 같다.

    gold의 값은 구간의 시각을 가지므로 기준 시각을 따라 달라진다(INGEST-R19).
    """
    now = json.loads(to_json(expect(inject(events(), ALL, 7, BASE))))
    later_events = list(generate(Plan(seed=7, count=1000, base_time_ms=BASE + HOUR_MS)))
    later = json.loads(to_json(expect(inject(later_events, ALL, 7, BASE + HOUR_MS))))

    assert now.pop("gold") != later.pop("gold")
    assert now == later
