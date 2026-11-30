"""FastAPI query service for the migrated gateway request counter.

Reads raw `http_requests_total` samples from two Prometheus shards:
samples before the switchover instant come from the old shard, samples
from that instant onward come from the new shard.
"""
from __future__ import annotations

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel

import backfill
import core
import prom_client
from config import Settings, SwitchoverStore, load_initial_switchover


def _make_shard_fetcher(client: httpx.AsyncClient):
    """Build a fetcher (shard, lo, hi) -> sorted [(t, value)].

    Reads via the Prometheus HTTP API and raises QueryError subclasses on
    shard/Prometheus problems, including AmbiguousSeries when the
    selector matches more than one series on that shard.
    """

    async def fetcher(shard: str, lo: float, hi: float, selector: str):
        base_url = settings.old_shard_url if shard == "old" else settings.new_shard_url
        try:
            series = await prom_client.fetch_matrix(
                client, base_url, selector, lo, hi, settings.http_timeout
            )
        except prom_client.PromReadError as exc:
            raise core.ShardUnavailable(shard, str(exc)) from exc
        if len(series) > 1:
            label_sets = [s.get("metric", {}) for s in series]
            raise core.AmbiguousSeries(
                f"selector {selector!r} matched {len(series)} series on the "
                f"{shard} shard: {label_sets}; refine `labels`"
            )
        samples = []
        if series:
            for ts, val in series[0].get("values", []):
                t = float(ts)
                if lo <= t <= hi:
                    samples.append((t, float(val)))
        samples.sort(key=lambda s: s[0])
        return samples

    return fetcher


def _bound_fetcher(client: httpx.AsyncClient, selector: str):
    raw = _make_shard_fetcher(client)

    async def fetcher(shard: str, lo: float, hi: float):
        return await raw(shard, lo, hi, selector)

    return fetcher


settings = Settings()
store = SwitchoverStore(load_initial_switchover())
state = backfill.BackfillStateStore(
    settings.state_file, settings.initial, settings.metric, settings.labels
)
backfiller = backfill.BackfillService(state, store, settings.baseline_lookback)

app = FastAPI(
    title="gateway-counter-query",
    version="1.0.0",
    description="Query http_requests_total across an old/new Prometheus shard switchover.",
)


def _num(x: float):
    """Render integral floats as ints for readability."""
    f = float(x)
    return int(f) if f.is_integer() else f


@app.exception_handler(core.QueryError)
async def query_error_handler(_request, exc: core.QueryError):
    return JSONResponse(
        status_code=exc.http_status,
        content={"status": "error", "error": exc.error, "detail": exc.detail},
    )


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/config")
async def get_config():
    sw = store.snapshot()
    confirmed = state.snapshot()
    return {
        "switchover": _num(sw),
        "switchover_rfc3339": core.rfc3339(sw),
        "old_shard_url": settings.old_shard_url,
        "new_shard_url": settings.new_shard_url,
        "baseline_lookback_seconds": _num(settings.baseline_lookback),
        "backfill": {
            "initial": _num(confirmed["initial"]),
            "initial_rfc3339": core.rfc3339(confirmed["initial"]),
            "metric": confirmed["metric"],
            "labels": confirmed["labels"],
            "state_file": settings.state_file,
        },
    }


class SwitchoverUpdate(BaseModel):
    switchover: float | int | str


@app.put("/config/switchover")
async def put_switchover(body: SwitchoverUpdate):
    """Move the switchover instant. Queries already in flight keep the
    value they captured when they were accepted."""
    value = core.parse_time(body.switchover)
    old, new = store.update(value)
    return {
        "status": "success",
        "old": _num(old),
        "new": _num(new),
        "new_rfc3339": core.rfc3339(new),
    }


@app.get("/query")
async def query(
    start: str = Query(..., description="unix seconds or RFC3339"),
    end: str = Query(..., description="unix seconds or RFC3339"),
    metric: str = Query("http_requests_total"),
    labels: str | None = Query(
        None, description='optional label matchers, e.g. job="gateway",instance="gw-1"'
    ),
):
    start_ts = core.parse_time(start)
    end_ts = core.parse_time(end)
    if not end_ts > start_ts:
        raise core.InvalidRequest("end must be greater than start")
    selector = core.build_selector(metric, labels)

    # acceptance-time snapshot: later PUT /config/switchover calls do not
    # affect this in-flight query
    switchover = store.snapshot()
    lookback = settings.baseline_lookback

    async with httpx.AsyncClient() as client:
        result = await core.execute_query(
            start_ts, end_ts, selector, switchover, lookback,
            _bound_fetcher(client, selector),
        )

    return {
        "status": "success",
        "selector": result["selector"],
        "start": _num(result["start"]),
        "end": _num(result["end"]),
        "switchover": _num(result["switchover"]),
        "switchover_rfc3339": core.rfc3339(result["switchover"]),
        "baseline": {
            "time": _num(result["baseline"]["time"]),
            "value": _num(result["baseline"]["value"]),
            "shard": result["baseline"]["shard"],
        },
        "total": _num(result["total"]),
        "resets": result["resets"],
        "samples": [
            {"time": _num(s["time"]), "value": _num(s["value"]), "shard": s["shard"]}
            for s in result["samples"]
        ],
        "deltas": [
            {"time": _num(d["time"]), "delta": _num(d["delta"]),
             "reset": d["reset"], "shard": d["shard"]}
            for d in result["deltas"]
        ],
        "shards_queried": result["shards_queried"],
        "fetch_ranges": {
            k: {"start": _num(v["start"]), "end": _num(v["end"])}
            for k, v in result["fetch_ranges"].items()
        },
    }


class BackfillRequest(BaseModel):
    target: float | int | str


def _backfill_summary(result: dict, target: float) -> dict:
    confirmed = result["confirmed"]
    from_progress = result["from_progress"]
    return {
        "status": "success",
        "already_covered": result["already_covered"],
        "target": _num(target),
        "target_rfc3339": core.rfc3339(target),
        "from_progress": _num(from_progress),
        "from_progress_rfc3339": core.rfc3339(from_progress),
        "increment": _num(result["increment"]),
        "resets_added": result["resets_added"],
        "switchover": _num(result["switchover"]),
        "switchover_rfc3339": core.rfc3339(result["switchover"]),
        "confirmed": {
            "initial": _num(confirmed["initial"]),
            "progress": _num(confirmed["progress"]),
            "progress_rfc3339": core.rfc3339(confirmed["progress"]),
            "total": _num(confirmed["total"]),
            "resets": confirmed["resets"],
            "last_target": (
                None if confirmed["last_target"] is None
                else _num(confirmed["last_target"])
            ),
            "last_success": (
                None if confirmed["last_success"] is None
                else _num(confirmed["last_success"])
            ),
            "last_success_rfc3339": (
                None if confirmed["last_success"] is None
                else core.rfc3339(confirmed["last_success"])
            ),
        },
    }


@app.post("/backfill")
async def post_backfill(body: BackfillRequest):
    """Advance the confirmed cumulative count up to `target`.

    The increment over the confirmed progress is computed exactly like
    GET /query. On success the total and the progress instant become
    visible together; failures and switchover rollbacks leave the
    previously confirmed state untouched (the error says why).
    """
    target = core.parse_time(body.target)
    async with httpx.AsyncClient() as client:
        result = await backfiller.backfill(
            target, _bound_fetcher(client, state.snapshot()["selector"])
        )
    return _backfill_summary(result, target)


@app.get("/backfill")
async def get_backfill():
    """Show the confirmed total and progress (no shard access)."""
    confirmed = state.snapshot()
    return {
        "status": "success",
        "in_progress": backfiller.in_progress,
        "initial": _num(confirmed["initial"]),
        "initial_rfc3339": core.rfc3339(confirmed["initial"]),
        "progress": _num(confirmed["progress"]),
        "progress_rfc3339": core.rfc3339(confirmed["progress"]),
        "total": _num(confirmed["total"]),
        "resets": confirmed["resets"],
        "last_target": (
            None if confirmed["last_target"] is None
            else _num(confirmed["last_target"])
        ),
        "last_success": (
            None if confirmed["last_success"] is None
            else _num(confirmed["last_success"])
        ),
        "last_success_rfc3339": (
            None if confirmed["last_success"] is None
            else core.rfc3339(confirmed["last_success"])
        ),
        "selector": confirmed["selector"],
        "state_file": settings.state_file,
        "loaded_from_disk": state.loaded_from_disk,
    }


@app.get("/metrics", response_class=PlainTextResponse)
async def metrics():
    """Confirmed cumulative value + progress in Prometheus text format.

    Served straight from memory (the persisted confirmed state), so it
    responds even while a backfill is waiting on a shard: the scrape
    shows the last confirmed values and gateway_backfill_in_progress=1.
    """
    body = backfill.render_metrics(state.snapshot(), backfiller.in_progress)
    return PlainTextResponse(
        body, media_type="text/plain; version=0.0.4; charset=utf-8"
    )
