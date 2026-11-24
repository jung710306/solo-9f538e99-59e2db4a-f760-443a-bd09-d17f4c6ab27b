"""Local sample target exposing a Prometheus latency histogram.

Two instances of this app are started with different ``SAMPLE_BUCKETS``
values so the verifier has to cope with differing bucket layouts.

Runtime controls (used by tests and demos):

* ``POST /drill``   -- run a latency drill: allocate a per-process request
                       number, sleep ``wait_seconds`` and record the actually
                       measured duration into the histogram and the drill
                       bookkeeping (body: ``{"wait_seconds": 1.5}``)
* ``POST /inject``  -- add one or more request observations directly
                       body: ``{"duration_seconds": 0.23, "count": 1}``
* ``POST /restart`` -- simulate a process restart: new run id, new process
                       start time, all counters reset to zero.  Drill
                       history is kept so restarts are visible to queries;
                       a drill that started before the restart is discarded
                       when it later finishes.
* ``GET  /requests``-- drill records/summaries for a UTC whole-second window
* ``GET  /state``   -- inspect the in-memory counters
"""

from __future__ import annotations

import asyncio
import os
import time

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from .drill_store import (
    DEFAULT_DETAIL_BUDGET,
    MAX_WINDOW_SECONDS,
    DrillStore,
    InFlight,
)

METRIC_NAME = "http_request_duration_seconds"
DEFAULT_BUCKETS_A = "0.05,0.1,0.25,0.5,1,2.5,5"
DEFAULT_BUCKETS_B = "0.1,0.3,0.7,1.5,3,6"
# Keep drill sleeps bounded so a demo call cannot hang a target for minutes.
MAX_DRILL_WAIT_SECONDS = 60.0


class InjectBody(BaseModel):
    duration_seconds: float = Field(..., ge=0)
    count: int = Field(1, ge=1, le=100_000)


class DrillBody(BaseModel):
    wait_seconds: float = Field(
        0.0, ge=0, le=MAX_DRILL_WAIT_SECONDS, description="演练请求等待秒数"
    )


class TargetState:
    def __init__(self, instance_id: str, boundaries: list[float]) -> None:
        self.instance_id = instance_id
        self.boundaries = boundaries
        self.drill = DrillStore(instance_id)
        # DrillStore already initialised the first process identity; only the
        # histogram counters and bookkeeping fields need zeroing.
        self.bucket_counts: dict[float, int] = {b: 0 for b in self.boundaries}
        self.total_count = 0
        self.total_sum = 0.0
        self.scrape_seq = 0
        self.restart_count = 1

    def reset_counters(self) -> None:
        """Restart the (simulated) process: rotate identity, zero counters."""
        self.drill.restart()
        self.bucket_counts: dict[float, int] = {b: 0 for b in self.boundaries}
        self.total_count = 0
        self.total_sum = 0.0
        self.scrape_seq = 0
        self.restart_count += 1

    # Backwards-compatible aliases used by /metrics and tests.
    @property
    def run_id(self) -> str:
        return self.drill.run_id

    @property
    def process_start(self) -> float:
        return self.drill.process_start

    def inject(self, duration: float, count: int) -> None:
        for boundary in self.boundaries:
            if duration <= boundary:
                self.bucket_counts[boundary] += count
        self.total_count += count
        self.total_sum += duration * count

    def begin_drill(self) -> InFlight:
        return self.drill.begin()

    def finish_drill(self, record: InFlight, duration: float) -> bool:
        """Record a finished drill when it still belongs to this process."""
        counted = self.drill.complete(record, duration)
        if counted:
            self.inject(duration, 1)
        return counted


def _read_buckets(instance_id: str) -> list[float]:
    raw = os.environ.get("SAMPLE_BUCKETS")
    if raw is None:
        raw = DEFAULT_BUCKETS_A if instance_id.endswith("a") else DEFAULT_BUCKETS_B
    values = [float(part.strip()) for part in raw.split(",") if part.strip()]
    if not values:
        raise ValueError("SAMPLE_BUCKETS must contain at least one boundary")
    return sorted(values)


def create_app() -> FastAPI:
    instance_id = os.environ.get("INSTANCE_ID", "sample-a")
    state = TargetState(instance_id, _read_buckets(instance_id))
    app = FastAPI(title=f"sample-target-{instance_id}", version="1.1.0")
    app.state.target = state

    @app.post("/inject", tags=["演练"])
    def inject(body: InjectBody) -> dict:
        state.inject(body.duration_seconds, body.count)
        return {"ok": True, "total_count": state.total_count}

    @app.post("/drill", tags=["演练"])
    async def drill(body: DrillBody) -> dict:
        """Run a latency drill and return its measured duration.

        The request number is allocated at start time; the duration is
        measured with a monotonic clock around the actual sleep.  If the
        process is restarted while the drill is in flight, its result is
        discarded on completion and never enters the new histogram.
        """
        record = state.begin_drill()
        started_monotonic = time.monotonic()
        try:
            await asyncio.sleep(body.wait_seconds)
        finally:
            duration = time.monotonic() - started_monotonic
            counted = state.finish_drill(record, duration)
        return {
            "ok": True,
            "instance_id": state.instance_id,
            "request_no": record.request_no,
            "run_id": record.run_id,
            "started_at": record.started_at,
            "wait_seconds": body.wait_seconds,
            "measured_duration_seconds": round(duration, 6),
            "counted": counted,
        }

    @app.post("/restart", tags=["演练"])
    def restart() -> dict:
        state.reset_counters()
        return {"ok": True, "run_id": state.run_id}

    @app.get("/requests", tags=["演练"])
    def requests(
        start: int = Query(
            ...,
            description="窗口起点（UTC 整秒，Unix 时间戳），含起点",
        ),
        end: int = Query(
            ...,
            description="窗口终点（UTC 整秒，Unix 时间戳），不含终点",
        ),
        detail_budget: int = Query(
            DEFAULT_DETAIL_BUDGET,
            ge=1,
            le=DEFAULT_DETAIL_BUDGET,
            description="最多逐秒返回明细的秒数，其余只给汇总",
        ),
    ) -> dict:
        if end <= start:
            raise HTTPException(status_code=422, detail="end 必须大于 start（[start, end)）")
        if end - start > MAX_WINDOW_SECONDS:
            raise HTTPException(
                status_code=422,
                detail=f"窗口长度不能超过 {MAX_WINDOW_SECONDS} 秒",
            )
        return state.drill.query_window(start, end, detail_budget=detail_budget)

    @app.get("/state")
    def get_state() -> dict:
        return {
            "instance_id": state.instance_id,
            "run_id": state.run_id,
            "process_start_time_seconds": state.process_start,
            "boundaries": state.boundaries,
            "bucket_counts": state.bucket_counts,
            "count": state.total_count,
            "sum": state.total_sum,
            "restart_count": state.restart_count,
            "drill_totals": dict(state.drill.totals_snapshot()),
        }

    # Plain-text exposition, returned with the Prometheus content type.
    @app.get("/metrics", response_class=PlainTextResponse)
    def render_metrics() -> PlainTextResponse:
        lines = [
            f"# HELP {METRIC_NAME} request latency in seconds",
            f"# TYPE {METRIC_NAME} histogram",
        ]
        for boundary, value in state.bucket_counts.items():
            lines.append(
                f'{METRIC_NAME}_bucket{{le="{boundary:g}",run_id="{state.run_id}"}} {value}'
            )
        lines.append(
            f'{METRIC_NAME}_bucket{{le="+Inf",run_id="{state.run_id}"}} {state.total_count}'
        )
        lines.append(f'{METRIC_NAME}_count{{run_id="{state.run_id}"}} {state.total_count}')
        lines.append(f'{METRIC_NAME}_sum{{run_id="{state.run_id}"}} {state.total_sum}')
        lines.extend(
            [
                "# HELP process_start_time_seconds start time of the process since unix epoch",
                "# TYPE process_start_time_seconds gauge",
                f"process_start_time_seconds {state.process_start:.6f}",
                "# HELP sample_scrape_seq number of scrapes served since process start",
                "# TYPE sample_scrape_seq gauge",
                f"sample_scrape_seq {state.scrape_seq}",
            ]
        )
        state.scrape_seq += 1
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")

    return app


app = create_app()
