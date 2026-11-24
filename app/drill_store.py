"""Bookkeeping for latency-drill requests inside one sample target.

A drill request is allocated a per-process request number when it *starts*,
then sleeps for a caller-chosen number of seconds and records its actually
measured duration when it finishes.  Completed requests feed two structures,
both keyed by the UTC whole second in which the request started:

* a per-second **summary** (completed count / min / max duration), maintained
  incrementally so a range query can answer every second from the summary and
  only needs per-request details for a bounded number of seconds;
* per-second **detail records**, capped at :data:`DETAILS_PER_SECOND` (10).
  When the cap is exceeded the slowest requests are retained; ties keep the
  smaller request number -- the same ordering used by the final ranking, so a
  dropped request can never outrank a retained one.

Restarts rotate the run id but deliberately keep the history.  A request that
started in an earlier process and finishes after the restart is *not* counted
towards the new process: it neither touches its histogram nor its drill
history (``complete`` returns ``False`` in that case).
"""

from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field

# At most this many completed-request details are kept per instance per
# starting second.
DETAILS_PER_SECOND = 10
# Per-second buckets older than this are pruned lazily.  Query windows are
# bounded to the last 10 minutes, so 15 minutes always covers them.
RETENTION_SECONDS = 900.0
# Hard safety cap on the number of retained per-second buckets.
MAX_SECONDS = 2000
# A query window may request details for at most this many seconds; every
# other second is answered from the pre-maintained summary only.
DEFAULT_DETAIL_BUDGET = 60
MAX_WINDOW_SECONDS = 600


@dataclass(frozen=True)
class DrillRecord:
    """One completed drill request."""

    request_no: int
    started_at: float
    duration_seconds: float
    run_id: str


@dataclass
class DrillSecond:
    """Summary + capped details for requests that started in one UTC second."""

    second: int
    completed: int = 0
    max_duration: float = 0.0
    min_duration: float | None = None
    details: list[DrillRecord] = field(default_factory=list)

    def add(self, record: DrillRecord) -> None:
        self.completed += 1
        if record.duration_seconds > self.max_duration:
            self.max_duration = record.duration_seconds
        if self.min_duration is None or record.duration_seconds < self.min_duration:
            self.min_duration = record.duration_seconds
        self.details.append(record)
        # Slowest first; on equal duration the smaller request number wins.
        self.details.sort(key=lambda item: (-item.duration_seconds, item.request_no))
        del self.details[DETAILS_PER_SECOND:]


@dataclass(frozen=True)
class InFlight:
    """A drill request that has started but not yet finished."""

    request_no: int
    started_at: float
    run_id: str


class DrillStore:
    """All drill state for one instance; synchronous, single event loop."""

    def __init__(
        self, instance_id: str, retention_seconds: float = RETENTION_SECONDS
    ) -> None:
        self.instance_id = instance_id
        self.retention_seconds = retention_seconds
        self.run_id = uuid.uuid4().hex[:12]
        self.process_start = time.time()
        # Per-process monotonically increasing request number; reset on restart.
        self.request_seq = 0
        # Only *real* restarts land here; the initial process start lives in
        # ``initial_start`` so it is never mistaken for a coverage hole.
        self.restart_events: list[float] = []
        self.initial_start = self.process_start
        self.seconds: dict[int, DrillSecond] = {}
        self.in_flight: dict[tuple[str, int], InFlight] = {}
        self.total_started = 0
        self.total_completed = 0
        # Finished after a restart and therefore not counted anywhere.
        self.total_discarded = 0

    # ------------------------------------------------------------------ #
    # Write side
    # ------------------------------------------------------------------ #

    def begin(self) -> InFlight:
        """Allocate a request number and register the request as in flight."""
        self.request_seq += 1
        self.total_started += 1
        record = InFlight(
            request_no=self.request_seq,
            started_at=time.time(),
            run_id=self.run_id,
        )
        self.in_flight[(record.run_id, record.request_no)] = record
        self._prune(record.started_at)
        return record

    def complete(self, record: InFlight, duration_seconds: float) -> bool:
        """Settle a finished request.

        Returns ``True`` when it belongs to the current process and was
        recorded; ``False`` when a restart happened in the meantime, in which
        case it is discarded and must not reach the new process's histogram
        either.
        """
        self.in_flight.pop((record.run_id, record.request_no), None)
        if record.run_id != self.run_id:
            self.total_discarded += 1
            return False

        self.total_completed += 1
        second = int(record.started_at)
        bucket = self.seconds.get(second)
        if bucket is None:
            bucket = DrillSecond(second=second)
            self.seconds[second] = bucket
        bucket.add(
            DrillRecord(
                request_no=record.request_no,
                started_at=record.started_at,
                duration_seconds=duration_seconds,
                run_id=record.run_id,
            )
        )
        self._prune(record.started_at)
        return True

    def restart(self) -> None:
        """Rotate the process identity; history and old in-flight stay."""
        self.run_id = uuid.uuid4().hex[:12]
        self.process_start = time.time()
        self.request_seq = 0
        self.restart_events.append(self.process_start)
        self._prune(self.process_start)

    # ------------------------------------------------------------------ #
    # Read side
    # ------------------------------------------------------------------ #

    def has_coverage_gap(self, start: int, end: int) -> bool:
        """True when a *restart* boundary falls inside [start, end).

        The initial process start is not a hole (the process is alive from
        that moment), so only explicit restart events are considered.
        """
        return any(start <= event < end for event in self.restart_events)

    def in_flight_in_window(self, start: int, end: int) -> list[InFlight]:
        return [
            record
            for record in self.in_flight.values()
            if start <= record.started_at < end
        ]

    def query_window(
        self, start: int, end: int, detail_budget: int = DEFAULT_DETAIL_BUDGET
    ) -> dict:
        """Return summaries for every second and details for the slowest ones.

        ``detail_budget`` bounds how many seconds carry per-request details;
        the remaining seconds are represented by their summary only.  Seconds
        are chosen by maximum duration (descending), then second value
        ascending, so details always cover the seconds most likely to hold
        the globally slowest requests.
        """
        if end <= start:
            raise ValueError("window end must be greater than start")
        if end - start > MAX_WINDOW_SECONDS:
            raise ValueError(f"window must not exceed {MAX_WINDOW_SECONDS} seconds")
        detail_budget = max(1, min(detail_budget, DEFAULT_DETAIL_BUDGET))

        self._prune(time.time())
        present = {
            second: bucket
            for second, bucket in self.seconds.items()
            if start <= second < end
        }
        chosen = sorted(
            present.values(),
            key=lambda bucket: (-bucket.max_duration, bucket.second),
        )[:detail_budget]
        scanned_seconds = sorted(bucket.second for bucket in chosen)
        scanned = set(scanned_seconds)
        in_flight = self.in_flight_in_window(start, end)

        seconds_payload: list[dict] = []
        for second in range(start, end):
            bucket = present.get(second)
            in_flight_here = sum(
                1 for record in in_flight if int(record.started_at) == second
            )
            entry = {
                "second": second,
                "completed": bucket.completed if bucket else 0,
                "max_duration": bucket.max_duration if bucket else None,
                "min_duration": bucket.min_duration if bucket else None,
                "in_flight_started": in_flight_here,
                "details": (
                    [asdict(record) for record in bucket.details]
                    if bucket is not None and second in scanned
                    else []
                ),
            }
            seconds_payload.append(entry)

        return {
            "instance_id": self.instance_id,
            "run_id": self.run_id,
            "process_start_time_seconds": self.process_start,
            "initial_start_time_seconds": self.initial_start,
            "window": {"start": start, "end": end},
            "restart_events": list(self.restart_events),
            "in_flight": [asdict(record) for record in in_flight],
            "seconds": seconds_payload,
            "scanned_seconds": scanned_seconds,
            "detail_budget_seconds": detail_budget,
            "totals": {
                "started": self.total_started,
                "completed": self.total_completed,
                "discarded_after_restart": self.total_discarded,
                "in_flight_now": len(self.in_flight),
            },
        }

    def totals_snapshot(self) -> dict:
        return {
            "started": self.total_started,
            "completed": self.total_completed,
            "discarded_after_restart": self.total_discarded,
            "in_flight_now": len(self.in_flight),
        }

    # ------------------------------------------------------------------ #
    # Housekeeping
    # ------------------------------------------------------------------ #

    def _prune(self, now: float) -> None:
        # Prune relative to the newest bucket we hold rather than against an
        # absolute wall-clock cutoff: tests (and replays) may drive the store
        # with synthetic timestamps far in the past.
        if not self.seconds:
            return
        newest = max(self.seconds)
        cutoff = newest - int(self.retention_seconds)
        stale = [second for second in self.seconds if second < cutoff]
        for second in stale:
            del self.seconds[second]
        overflow = len(self.seconds) - MAX_SECONDS
        if overflow > 0:
            for second in sorted(self.seconds)[:overflow]:
                del self.seconds[second]
