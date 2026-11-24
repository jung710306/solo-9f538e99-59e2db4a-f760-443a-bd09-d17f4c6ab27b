"""Pure ranking logic for the slowest-request drill query.

The verifier asks every sample target for per-second summaries (and, for a
bounded number of seconds, per-request details) over a UTC whole-second
window ``[start, end)``.  This module owns everything that can be unit tested
without HTTP:

* window validation (UTC integer seconds, within the last 10 minutes);
* deciding which seconds get details (the slowest ones, capped at 60);
* merging details across instances into the global slowest-10 ranking;
* the safety gates that suspend a ranking -- unfinished requests inside the
  window, or an instance whose process restarted inside it;
* deciding whether a ranking built from bounded details can still be
  complete relative to summary-only seconds.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

# Query windows must live inside this horizon.
QUERY_HORIZON_SECONDS = 600
# Per instance at most this many seconds are read second-by-second.
DETAIL_BUDGET = 60
# How many slowest requests the answer contains.
TOP_N = 10


class WindowError(ValueError):
    """Raised when the requested UTC window is malformed or out of horizon."""


def validate_window(start: int, end: int, now: float | None = None) -> None:
    """Validate a half-open [start, end) UTC whole-second window."""
    if not isinstance(start, int) or not isinstance(end, int):
        raise WindowError("start/end must be UTC whole seconds (integer Unix epoch)")
    if end <= start:
        raise WindowError("end must be greater than start (window is [start, end))")
    current = time.time() if now is None else now
    if start < int(current) - QUERY_HORIZON_SECONDS:
        raise WindowError(
            f"window start is older than the {QUERY_HORIZON_SECONDS}-second horizon"
        )
    if end > int(current) + 1:
        raise WindowError("window end must not be in the future")
    if end - start > QUERY_HORIZON_SECONDS:
        raise WindowError(
            f"window length must not exceed {QUERY_HORIZON_SECONDS} seconds"
        )


def metrics_url_to_base(metrics_url: str) -> str:
    """Turn ``http://host:port/metrics`` into ``http://host:port``."""
    if "/metrics" not in metrics_url:
        raise ValueError(f"unexpected metrics URL: {metrics_url!r}")
    return metrics_url.split("/metrics", 1)[0]


@dataclass(frozen=True)
class RankedRequest:
    instance: str
    request_no: int
    started_at: float
    duration_seconds: float
    run_id: str

    def as_dict(self) -> dict:
        return {
            "instance": self.instance,
            "request_no": self.request_no,
            "started_at": self.started_at,
            "duration_seconds": self.duration_seconds,
            "run_id": self.run_id,
        }


def sort_key(record: RankedRequest) -> tuple:
    """Slowest first; ties: instance name then request number, ascending."""
    # Negate duration so the global sort stays ascending.
    return (-record.duration_seconds, record.instance, record.request_no)


def merge_ranking(
    instance_payloads: dict[str, dict], top_n: int = TOP_N
) -> tuple[list[RankedRequest], set[str]]:
    """Merge per-instance details into the global slowest-N list.

    Returns the ranking and the set of instances whose details were
    summary-only for at least one non-empty second (potential truncation).
    """
    merged: list[RankedRequest] = []
    truncated: set[str] = set()
    scanned_sets: dict[str, set[int]] = {}

    for instance, payload in instance_payloads.items():
        scanned_sets[instance] = set(payload.get("scanned_seconds", []))
        for second in payload.get("seconds", []):
            # Trust scanned_seconds, not the mere presence of details: a
            # summary-only second may still carry stale details in payloads.
            if second["second"] not in scanned_sets[instance]:
                continue
            for detail in second.get("details", []):
                merged.append(
                    RankedRequest(
                        instance=instance,
                        request_no=detail["request_no"],
                        started_at=detail["started_at"],
                        duration_seconds=detail["duration_seconds"],
                        run_id=detail["run_id"],
                    )
                )

    for instance, payload in instance_payloads.items():
        scanned = scanned_sets[instance]
        for second in payload.get("seconds", []):
            if second["second"] in scanned:
                continue
            if second.get("completed", 0) > 0:
                truncated.add(instance)
                break

    merged.sort(key=sort_key)
    return merged[:top_n], truncated


def is_ranking_complete(
    ranking: list[RankedRequest],
    instance_payloads: dict[str, dict],
    top_n: int = TOP_N,
) -> bool:
    """Check whether summary-only seconds could still beat the ranking.

    Details are only read for the 60 slowest seconds per instance.  A ranking
    is complete when no summary-only second holds a request that could enter
    the top-N (using each summary's max duration and the tie rule).
    """
    for instance, payload in instance_payloads.items():
        scanned = set(payload.get("scanned_seconds", []))
        for second in payload.get("seconds", []):
            if second["second"] in scanned:
                continue
            max_duration = second.get("max_duration")
            if not max_duration:
                continue
            if len(ranking) < top_n:
                return False
            cutoff = ranking[top_n - 1]
            # The unseen request is only guaranteed to lose when strictly
            # slower than the cutoff; an equal duration would tie on the
            # instance/request_no order and might displace it.
            if max_duration >= cutoff.duration_seconds:
                return False
    return True


def gate_reason(payload: dict, start: int, end: int) -> str | None:
    """Return a human-readable reason that suspends this instance's ranking."""
    instance = payload.get("instance_id", "未知实例")
    if payload.get("in_flight"):
        numbers = sorted(item["request_no"] for item in payload["in_flight"])
        return (
            f"实例 {instance} 在窗口内仍有 {len(numbers)} 个请求未结束"
            f"（请求号 {', '.join(map(str, numbers))}），暂缓排名"
        )
    window = payload.get("window", {})
    if window.get("start") != start or window.get("end") != end:
        return f"实例 {instance} 返回的窗口与请求窗口不一致，暂缓排名"
    # Only explicit restarts appear in restart_events; the initial process
    # start is reported separately and is not a coverage hole.
    events = [
        event
        for event in payload.get("restart_events", [])
        if start <= event < end
    ]
    if events:
        at = ", ".join(f"{event:.3f}" for event in events)
        return (
            f"实例 {instance} 在窗口内发生重启（时刻 {at}），该段记录缺失，"
            "暂缓排名"
        )
    return None


def block_instances(
    instance_payloads: dict[str, dict], start: int, end: int
) -> dict[str, str]:
    """Name every instance whose evidence is unsafe for ranking."""
    blocked: dict[str, str] = {}
    for name, payload in sorted(instance_payloads.items()):
        reason = gate_reason(payload, start, end)
        if reason is not None:
            blocked[name] = reason
    return blocked
