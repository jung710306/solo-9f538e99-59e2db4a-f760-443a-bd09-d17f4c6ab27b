"""Unit tests for the drill bookkeeping (cap, restart, window queries)."""

import time

import pytest

from app.drill_store import (
    DEFAULT_DETAIL_BUDGET,
    DETAILS_PER_SECOND,
    DrillRecord,
    DrillStore,
    InFlight,
    MAX_WINDOW_SECONDS,
)


def _store() -> DrillStore:
    # Effectively disable retention so tests can drive the clock manually.
    store = DrillStore("sample-a", retention_seconds=10**9)
    # Stabilise timestamps: pretend the process just started at second 1000.
    store.run_id = "run-1"
    store.process_start = 1000.0
    store.initial_start = 1000.0
    store.restart_events = []
    return store


def _inflight(store: DrillStore, no: int, started_at: float) -> InFlight:
    return InFlight(request_no=no, started_at=started_at, run_id=store.run_id)


def test_request_numbers_are_per_process_and_reset_on_restart():
    store = _store()
    first = store.begin()
    assert first.request_no == 1
    second = store.begin()
    assert second.request_no == 2
    store.restart()
    assert store.request_seq == 0
    third = store.begin()
    assert third.request_no == 1
    assert third.run_id != first.run_id


def test_complete_records_summary_and_details():
    store = _store()
    rec = _inflight(store, 1, 1000.2)
    assert store.complete(rec, 0.5) is True
    payload = store.query_window(1000, 1001)
    (second,) = payload["seconds"]
    assert second["completed"] == 1
    assert second["max_duration"] == pytest.approx(0.5)
    assert second["min_duration"] == pytest.approx(0.5)
    assert second["details"][0]["request_no"] == 1


def test_per_second_cap_keeps_slowest_and_tie_keeps_smaller_number():
    store = _store()
    # 12 requests starting in the same second; cap is 10.  All complete after
    # the last one starts so the buckets survive relative pruning.
    inflight = [_inflight(store, no, 1000.1) for no in range(1, 13)]
    for index, rec in enumerate(inflight, start=1):
        store.complete(rec, float(index) / 10)
    payload = store.query_window(1000, 1001)
    details = payload["seconds"][0]["details"]
    assert len(details) == DETAILS_PER_SECOND
    # Slowest ten: durations 0.3 .. 1.2 -> request numbers 12 down to 3.
    assert [d["request_no"] for d in details] == list(range(12, 2, -1))
    # Summary still counts every request.
    assert payload["seconds"][0]["completed"] == 12

    # Tie at the boundary: equal durations, smaller request number retained.
    store2 = _store()
    inflight2 = [_inflight(store2, no, 1000.1) for no in range(1, 13)]
    for rec in inflight2:
        store2.complete(rec, 0.4)
    details2 = store2.query_window(1000, 1001)["seconds"][0]["details"]
    assert [d["request_no"] for d in details2] == list(range(1, 11))


def test_request_finishing_after_restart_is_discarded():
    store = _store()
    old = store.begin()
    old_run = old.run_id
    store.restart()
    # The request from the old process finishes now: must not be counted.
    assert store.complete(old, 2.0) is False
    assert store.total_discarded == 1
    assert store.total_completed == 0
    payload = store.query_window(int(old.started_at), int(old.started_at) + 1)
    assert payload["seconds"][0]["completed"] == 0
    # And a new-process request is recorded normally.
    new = store.begin()
    assert store.complete(new, 0.1) is True
    assert new.run_id != old_run
    assert store.total_completed == 1


def test_coverage_gap_detects_restart_inside_window():
    store = _store()
    store.restart_events = [1005.0]
    assert store.has_coverage_gap(1003, 1008) is True
    assert store.has_coverage_gap(1005, 1006) is True  # restart at start counts
    assert store.has_coverage_gap(1006, 1008) is False
    assert store.has_coverage_gap(1000, 1005) is False  # end is exclusive
    # No restart at all (a fresh process) never has a coverage gap.
    store.restart_events = []
    assert store.has_coverage_gap(0, 10**9) is False


def test_in_flight_tracking_and_window_filter():
    store = _store()
    rec = store.begin()  # started "now", which is far after second 1000
    now = time.time()
    assert len(store.in_flight_in_window(int(now), int(now) + 1)) == 1
    assert store.in_flight_in_window(int(now) + 10, int(now) + 11) == []
    store.complete(rec, 0.01)
    assert store.in_flight_in_window(int(now), int(now) + 1) == []


def test_detail_budget_prefers_slowest_seconds():
    store = _store()
    # Three active seconds; budget of two means the fastest gets no details.
    store.complete(_inflight(store, 1, 1000.1), 0.1)
    store.complete(_inflight(store, 2, 1001.1), 0.9)
    store.complete(_inflight(store, 3, 1002.1), 0.5)
    payload = store.query_window(1000, 1003, detail_budget=2)
    assert payload["scanned_seconds"] == [1001, 1002]
    by_second = {item["second"]: item for item in payload["seconds"]}
    assert by_second[1000]["details"] == []
    assert by_second[1000]["completed"] == 1  # summary still present
    assert len(by_second[1001]["details"]) == 1


def test_detail_budget_is_capped_at_60():
    store = _store()
    for offset in range(70):
        store.complete(_inflight(store, offset + 1, 1000.0 + offset), 0.1)
    payload = store.query_window(1000, 1070, detail_budget=DEFAULT_DETAIL_BUDGET)
    assert len(payload["scanned_seconds"]) == DEFAULT_DETAIL_BUDGET


def test_query_window_rejects_bad_windows():
    store = _store()
    with pytest.raises(ValueError):
        store.query_window(1010, 1010)
    with pytest.raises(ValueError):
        store.query_window(0, MAX_WINDOW_SECONDS + 1)


def test_prune_drops_old_seconds_but_keeps_restart_events():
    # Default retention here: the long-retention test helper would disable it.
    store = DrillStore("sample-a")
    now = time.time()
    old_record = DrillRecord(
        request_no=1,
        started_at=now - 2000,
        duration_seconds=0.2,
        run_id=store.run_id,
    )
    fresh_record = DrillRecord(
        request_no=2,
        started_at=now,
        duration_seconds=0.3,
        run_id=store.run_id,
    )
    from app.drill_store import DrillSecond

    old_second = DrillSecond(second=int(now - 2000))
    old_second.add(old_record)
    store.seconds[int(now - 2000)] = old_second
    fresh_second = DrillSecond(second=int(now))
    fresh_second.add(fresh_record)
    store.seconds[int(now)] = fresh_second

    store._prune(now)
    assert int(now - 2000) not in store.seconds
    assert int(now) in store.seconds
    # Restart history and identity survive pruning.
    assert store.restart_events == []
    assert store.initial_start
