"""Unit tests for window validation, gating and the merged slowest ranking."""

import pytest

from app.ranking import (
    DETAIL_BUDGET,
    QUERY_HORIZON_SECONDS,
    RankedRequest,
    WindowError,
    block_instances,
    is_ranking_complete,
    merge_ranking,
    metrics_url_to_base,
    sort_key,
    validate_window,
)

NOW = 1_000_000.0


def _payload(
    instance="sample-a",
    seconds=None,
    scanned=None,
    in_flight=None,
    restart_events=None,
    start=999_940,
    end=1_000_000,
):
    return {
        "instance_id": instance,
        "run_id": "r1",
        "process_start_time_seconds": 999_000.0,
        "window": {"start": start, "end": end},
        "restart_events": restart_events or [],
        "in_flight": in_flight or [],
        "seconds": seconds or [],
        "scanned_seconds": scanned if scanned is not None else [s["second"] for s in (seconds or [])],
        "detail_budget_seconds": DETAIL_BUDGET,
        "totals": {},
    }


def _second(second, completed=1, max_duration=1.0, details=None):
    return {
        "second": second,
        "completed": completed,
        "max_duration": max_duration if completed else None,
        "min_duration": max_duration if completed else None,
        "in_flight_started": 0,
        "details": details
        if details is not None
        else [
            {
                "request_no": 1,
                "started_at": second + 0.1,
                "duration_seconds": max_duration,
                "run_id": "r1",
            }
        ],
    }


# --------------------------------------------------------------------------- #
# Window validation
# --------------------------------------------------------------------------- #


def test_validate_window_accepts_half_open_utc_seconds():
    validate_window(int(NOW) - 30, int(NOW), now=NOW)  # no exception


def test_validate_window_rejects_reversed_and_equal_bounds():
    with pytest.raises(WindowError):
        validate_window(100, 100, now=NOW)
    with pytest.raises(WindowError):
        validate_window(101, 100, now=NOW)


def test_validate_window_rejects_horizon_overflow():
    with pytest.raises(WindowError):
        validate_window(int(NOW) - QUERY_HORIZON_SECONDS - 1, int(NOW), now=NOW)
    with pytest.raises(WindowError):
        validate_window(int(NOW) - QUERY_HORIZON_SECONDS, int(NOW) + 2, now=NOW)
    with pytest.raises(WindowError):
        validate_window(int(NOW) - QUERY_HORIZON_SECONDS, int(NOW) + 1, now=NOW)


def test_validate_window_allows_one_second_clock_skew():
    # end == int(now)+1 is tolerated to avoid off-by-one rejections.
    validate_window(int(NOW) - 10, int(NOW) + 1, now=NOW)


def test_metrics_url_to_base():
    assert (
        metrics_url_to_base("http://sample-a:9101/metrics")
        == "http://sample-a:9101"
    )


# --------------------------------------------------------------------------- #
# Gating
# --------------------------------------------------------------------------- #


def test_gate_blocks_in_flight_requests():
    payload = _payload(
        in_flight=[{"request_no": 7, "started_at": 999_950.0, "run_id": "r1"}]
    )
    reasons = block_instances({"sample-a": payload}, 999_940, 1_000_000)
    assert "sample-a" in reasons
    assert "未结束" in reasons["sample-a"]
    assert "7" in reasons["sample-a"]


def test_gate_blocks_restart_inside_window():
    payload = _payload(restart_events=[999_960.0])
    reasons = block_instances({"sample-a": payload}, 999_940, 1_000_000)
    assert "sample-a" in reasons
    assert "重启" in reasons["sample-a"]


def test_gate_silent_when_history_is_clean():
    # A fresh process reports no restart events at all.
    payload = _payload(restart_events=[])
    assert block_instances({"sample-a": payload}, 999_940, 1_000_000) == {}


def test_gate_ignores_initial_start_and_restart_at_exclusive_end():
    # Restart exactly at the exclusive end is outside [start, end).
    payload = _payload(restart_events=[1_000_000.0])
    assert block_instances({"sample-a": payload}, 999_940, 1_000_000) == {}


# --------------------------------------------------------------------------- #
# Ranking
# --------------------------------------------------------------------------- #


def test_merge_ranking_sorts_slowest_with_tie_rules():
    pa = _payload(
        seconds=[
            _second(
                10,
                completed=2,
                details=[
                    {"request_no": 2, "started_at": 10.2, "duration_seconds": 0.9, "run_id": "r1"},
                    {"request_no": 1, "started_at": 10.1, "duration_seconds": 0.5, "run_id": "r1"},
                ],
            )
        ]
    )
    pb = _payload(
        instance="sample-b",
        seconds=[
            _second(
                11,
                details=[
                    {"request_no": 1, "started_at": 11.1, "duration_seconds": 0.9, "run_id": "r2"}
                ],
            )
        ],
    )
    ranking, truncated = merge_ranking({"sample-a": pa, "sample-b": pb})
    assert truncated == set()
    # Two 0.9s requests: instance name ascending -> sample-a first.
    assert ranking[0].instance == "sample-a"
    assert ranking[0].request_no == 2
    assert ranking[1].instance == "sample-b"
    assert ranking[2].request_no == 1
    # sort_key is fully deterministic and ordered slowest-first.
    keys = [sort_key(item) for item in ranking]
    assert keys == sorted(keys)


def test_merge_ranking_limits_to_top_n():
    seconds = [
        _second(
            10,
            completed=12,
            max_duration=5.0,
            details=[
                {
                    "request_no": no,
                    "started_at": 10.0,
                    "duration_seconds": float(no),
                    "run_id": "r1",
                }
                for no in range(1, 11)
            ],
        )
    ]
    payload = _payload(seconds=seconds)
    ranking, _ = merge_ranking({"sample-a": payload}, top_n=10)
    assert len(ranking) == 10
    assert ranking[0].duration_seconds == 10.0


def test_summary_only_second_is_flagged_as_truncated():
    seconds = [
        _second(10, max_duration=0.4),
        _second(11, max_duration=0.9),
    ]
    payload = _payload(seconds=seconds, scanned=[11])
    ranking, truncated = merge_ranking({"sample-a": payload})
    assert truncated == {"sample-a"}
    # Only the scanned second contributes details; second 10 is summary-only.
    assert len(ranking) == 1
    assert ranking[0].duration_seconds == 0.9


def test_ranking_completeness_against_summary_only_seconds():
    scanned_detail = {
        "request_no": 1,
        "started_at": 10.0,
        "duration_seconds": 0.5,
        "run_id": "r1",
    }
    # An unscanned, *empty* second cannot change anything -> complete.
    empty_second = {
        "second": 11,
        "completed": 0,
        "max_duration": None,
        "min_duration": None,
        "in_flight_started": 0,
        "details": [],
    }
    payload = _payload(
        seconds=[_second(10, details=[scanned_detail]), empty_second],
        scanned=[10],
    )
    ranking, _ = merge_ranking({"sample-a": payload})
    assert is_ranking_complete(ranking, {"sample-a": payload}) is True

    # A full top-10 ranking with cutoff 0.5: an unscanned second whose max is
    # 0.4 cannot beat it, so the ranking stays complete...
    full = [
        RankedRequest(
            instance="sample-a",
            request_no=no,
            started_at=10.0,
            duration_seconds=0.5,
            run_id="r1",
        )
        for no in range(1, 11)
    ]
    payload["seconds"].append(
        {"second": 12, "completed": 1, "max_duration": 0.4,
         "min_duration": 0.4, "in_flight_started": 0, "details": []}
    )
    assert is_ranking_complete(full, {"sample-a": payload}) is True

    # ...but an unscanned max equal to the cutoff could tie and displace.
    payload["seconds"][-1]["max_duration"] = 0.5
    assert is_ranking_complete(full, {"sample-a": payload}) is False

    # Any non-empty unscanned second makes a short ranking incomplete.
    payload["seconds"][-1]["max_duration"] = 0.1
    assert is_ranking_complete(ranking, {"sample-a": payload}) is False


def test_ranked_request_serialisation():
    item = RankedRequest(
        instance="sample-a",
        request_no=3,
        started_at=12.5,
        duration_seconds=0.8,
        run_id="r1",
    )
    assert item.as_dict() == {
        "instance": "sample-a",
        "request_no": 3,
        "started_at": 12.5,
        "duration_seconds": 0.8,
        "run_id": "r1",
    }
