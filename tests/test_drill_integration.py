"""End-to-end tests for latency drills and the slowest-request ranking.

Spins up the same three real uvicorn processes as the main integration
suite: two sample targets plus a verifier scraping them.  All timestamps are
UTC whole-second Unix epochs and windows are half-open [start, end).
"""

from __future__ import annotations

import asyncio
import os
import time

import httpx
import pytest
import uvicorn

from app.main import create_app
from app.sample_target import create_app as create_target_app

PORTS = {"a": 9301, "b": 9302, "verifier": 9300}
BUCKETS_A = "0.05,0.1,0.25,0.5,1,2.5,5"
BUCKETS_B = "0.1,0.3,0.7,1.5,3,6"


class Server:
    def __init__(self, name, port, app_factory, env=None):
        self.name, self.port, self.app_factory, self.env = name, port, app_factory, env or {}

    async def start(self):
        old = {k: os.environ.get(k) for k in self.env}
        os.environ.update(self.env)
        try:
            app = self.app_factory()
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        self.server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=self.port, log_level="error")
        )
        self._task = asyncio.create_task(self.server.serve())
        await _wait_port(self.port)

    async def stop(self):
        self.server.should_exit = True
        await asyncio.wait_for(self._task, timeout=5)
        # Give the OS a moment to release the port before the next fixture
        # reuses it, otherwise a new uvicorn can briefly answer on a socket
        # still bound by the shutting-down process.
        await asyncio.sleep(0.3)


async def _wait_port(port, timeout=8.0):
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient() as client:
        while time.monotonic() < deadline:
            try:
                await client.get(f"http://127.0.0.1:{port}/state")
                return
            except httpx.HTTPError:
                await asyncio.sleep(0.05)
    raise RuntimeError(f"port {port} never came up")


@pytest.fixture
async def servers():
    target_a = Server("a", PORTS["a"], create_target_app,
                      {"INSTANCE_ID": "sample-a", "SAMPLE_BUCKETS": BUCKETS_A})
    target_b = Server("b", PORTS["b"], create_target_app,
                      {"INSTANCE_ID": "sample-b", "SAMPLE_BUCKETS": BUCKETS_B})
    await asyncio.gather(target_a.start(), target_b.start())
    os.environ["SCRAPE_TARGETS"] = (
        f"sample-a=http://127.0.0.1:{PORTS['a']}/metrics,"
        f"sample-b=http://127.0.0.1:{PORTS['b']}/metrics"
    )
    verifier = Server("verifier", PORTS["verifier"], create_app)
    await verifier.start()
    yield {
        "verifier": f"http://127.0.0.1:{PORTS['verifier']}",
        "a": f"http://127.0.0.1:{PORTS['a']}",
        "b": f"http://127.0.0.1:{PORTS['b']}",
    }
    await verifier.stop()
    await asyncio.gather(target_a.stop(), target_b.stop())
    os.environ.pop("SCRAPE_TARGETS", None)


async def _drill(base, wait):
    async with httpx.AsyncClient(timeout=wait + 10) as client:
        resp = await client.post(f"{base}/drill", json={"wait_seconds": wait})
        return resp.json()


async def _restart(base):
    async with httpx.AsyncClient() as client:
        return (await client.post(f"{base}/restart")).json()


async def _slowest(verifier, start, end, budget=60):
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.get(
            f"{verifier}/slowest",
            params={"start": start, "end": end, "detail_budget": budget},
        )
        return resp


def _window_back(seconds):
    end = int(time.time()) + 1
    return end - seconds, end


# --------------------------------------------------------------------------- #


async def test_drill_allocates_request_numbers_and_feeds_histogram(servers):
    before = (await _state(servers["a"]))["count"]
    r1 = await _drill(servers["a"], 0.05)
    r2 = await _drill(servers["a"], 0.05)
    assert r1["request_no"] == 1
    assert r2["request_no"] == 2
    assert r1["run_id"] == r2["run_id"]
    assert r1["measured_duration_seconds"] >= 0.05
    assert r1["counted"] is True
    after = await _state(servers["a"])
    assert after["count"] == before + 2  # histogram received both drills


async def test_slowest_ranks_slowest_first_with_tie_rules(servers):
    # A: one slow 0.6s and one fast 0.2s drill; B: one 0.6s drill.
    fast = await _drill(servers["a"], 0.2)
    slow_a = await _drill(servers["a"], 0.6)
    slow_b = await _drill(servers["b"], 0.6)
    start, end = _window_back(30)
    resp = await _slowest(servers["verifier"], start, end)
    assert resp.status_code == 200
    body = resp.json()
    assert body["ranked"] is True
    slowest = body["slowest"]
    assert len(slowest) == 3
    # Strictly non-increasing duration (the global slowest-first ordering).
    durations = [item["duration_seconds"] for item in slowest]
    assert durations == sorted(durations, reverse=True)
    # The two long drills are the first two, the 0.2s drill is last.
    first_two = {
        (item["instance"], item["request_no"]) for item in slowest[:2]
    }
    assert first_two == {
        ("sample-a", slow_a["request_no"]),
        ("sample-b", slow_b["request_no"]),
    }
    assert (slowest[2]["instance"], slowest[2]["request_no"]) == (
        "sample-a",
        fast["request_no"],
    )
    for item in slowest:
        assert {"instance", "request_no", "started_at", "duration_seconds"} <= set(item)
    # Window membership uses start time and [start, end) semantics.
    assert all(start <= item["started_at"] < end for item in slowest)


async def test_exact_duration_tie_breaks_on_instance_then_request_no(servers):
    # Sleep jitter prevents exact ties over HTTP, so verify the deterministic
    # tie rule against the live payload shape via the ranking function; it
    # complements test_ranking.py with an end-to-end import context.
    async with httpx.AsyncClient() as client:
        assert (await client.get(f"{servers['a']}/state")).status_code == 200
    from app.ranking import RankedRequest, sort_key

    tied = [
        RankedRequest("sample-b", 1, 10.0, 0.6, "rb"),
        RankedRequest("sample-a", 2, 11.0, 0.6, "ra"),
        RankedRequest("sample-a", 1, 9.0, 0.6, "ra"),
    ]
    ordered = sorted(tied, key=sort_key)
    # Equal duration -> instance name asc, then request no asc.
    assert [(r.instance, r.request_no) for r in ordered] == [
        ("sample-a", 1),
        ("sample-a", 2),
        ("sample-b", 1),
    ]


async def test_in_flight_request_suspends_ranking_and_names_instance(servers):
    start, end = _window_back(30)
    # Launch a drill that stays in flight across the query.
    task = asyncio.create_task(_drill(servers["a"], 2.0))
    await asyncio.sleep(0.3)
    try:
        resp = await _slowest(servers["verifier"], start, end)
        body = resp.json()
        assert body["ranked"] is False
        assert "sample-a" in body["blocked_instances"]
        assert "未结束" in body["blocked_instances"]["sample-a"]
        assert body["slowest"] == []
    finally:
        await task


async def test_cross_window_completion_is_excluded_from_later_window(servers):
    # Start in window W1, finish in W2; the request belongs to W1 by start.
    start1 = int(time.time())
    result = await _drill(servers["a"], 1.5)
    end1 = start1 + 2
    # W1 contains the request even though it finished later.
    resp1 = await _slowest(servers["verifier"], start1, end1)
    body1 = resp1.json()
    assert body1["ranked"] is True
    assert any(
        item["request_no"] == result["request_no"] for item in body1["slowest"]
    )
    # A later window that excludes the start second sees nothing from A.
    # The end must stay at/below the current whole second (no future window).
    await asyncio.sleep(1.1)  # cross into the next UTC second first
    later_start = end1
    later_end = int(time.time()) + 1
    resp2 = await _slowest(servers["verifier"], later_start, later_end)
    assert resp2.status_code == 200
    body2 = resp2.json()
    assert body2["ranked"] is True
    assert all(item["instance"] != "sample-a" for item in body2["slowest"])


async def test_restart_discards_in_flight_drill_and_suspends_window(servers):
    # Start a drill on A, restart A while it sleeps, then let it finish.
    task = asyncio.create_task(_drill(servers["a"], 2.0))
    await asyncio.sleep(0.3)
    new_run = (await _restart(servers["a"]))["run_id"]
    finished = await task
    assert finished["counted"] is False
    assert finished["run_id"] != new_run

    state = await _state(servers["a"])
    # The discarded drill must not appear in the new process's histogram.
    assert state["count"] == 0
    assert state["drill_totals"]["discarded_after_restart"] >= 1

    # The window covering the restart must be suspended and name sample-a.
    start, end = _window_back(30)
    body = (await _slowest(servers["verifier"], start, end)).json()
    assert body["ranked"] is False
    assert "sample-a" in body["blocked_instances"]
    assert "重启" in body["blocked_instances"]["sample-a"]

    # A clean window entirely after the restart ranks normally.
    await _drill(servers["a"], 0.05)
    clean_start = int(time.time())
    await asyncio.sleep(0.2)
    body2 = (await _slowest(
        servers["verifier"], clean_start, int(time.time()) + 1
    )).json()
    assert body2["ranked"] is True
    assert all(
        item["run_id"] == new_run for item in body2["slowest"]
        if item["instance"] == "sample-a"
    )


async def test_per_second_cap_keeps_only_ten_details(servers):
    # 12 drills within one starting second is timing-dependent; instead drive
    # the target directly and verify via its /requests endpoint that at most
    # 10 details survive while the summary still counts all 12.
    async with httpx.AsyncClient(timeout=30) as client:
        await asyncio.gather(*[
            client.post(f"{servers['a']}/drill", json={"wait_seconds": 0.01})
            for _ in range(12)
        ])
    start, end = _window_back(20)
    async with httpx.AsyncClient() as client:
        payload = (await client.get(
            f"{servers['a']}/requests",
            params={"start": start, "end": end},
        )).json()
    total_completed = sum(sec["completed"] for sec in payload["seconds"])
    total_details = sum(len(sec["details"]) for sec in payload["seconds"])
    assert total_completed == 12
    assert total_details <= 10


async def test_detail_budget_summary_only_note(servers):
    # Put completed requests in two different starting seconds.  With budget=1
    # only the slower second gets details; the other is summary-only and,
    # because the ranking could not absorb all its unknowns, the note must
    # explain that the top-10 may be incomplete.
    await _drill(servers["a"], 0.05)
    await asyncio.sleep(1.1)  # ensure a distinct UTC starting second
    await _drill(servers["a"], 0.3)
    start, end = _window_back(30)
    resp = await _slowest(servers["verifier"], start, end, budget=1)
    body = resp.json()
    # Ranking is still produced; the note explains summary-only seconds.
    assert body["ranked"] is True
    assert body["summary_only_note"] is not None
    assert "汇总" in body["summary_only_note"]


async def test_window_validation_rejects_bad_windows(servers):
    now = int(time.time())
    # Future end.
    resp = await _slowest(servers["verifier"], now - 5, now + 100)
    assert resp.status_code == 422
    # Reversed bounds.
    resp = await _slowest(servers["verifier"], now, now - 1)
    assert resp.status_code == 422
    # Beyond the 10-minute horizon.
    resp = await _slowest(servers["verifier"], now - 700, now - 650)
    assert resp.status_code == 422


async def test_docs_pages_are_served(servers):
    async with httpx.AsyncClient() as client:
        for base in (servers["verifier"], servers["a"], servers["b"]):
            resp = await client.get(f"{base}/docs")
            assert resp.status_code == 200
            resp = await client.get(f"{base}/openapi.json")
            assert resp.status_code == 200


async def _state(base):
    async with httpx.AsyncClient() as client:
        return (await client.get(f"{base}/state")).json()
