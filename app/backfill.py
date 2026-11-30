"""Confirmed backfill bookkeeping for the migrated gateway counter.

The backfill API extends the on-demand /query semantics into a resumable
job: the confirmed cumulative request count and the confirmed progress
instant are stored together, persisted atomically, and only advance when
a shard read succeeds *and* the switchover instant was not touched while
that read was in flight.

A rejected / failed attempt never mutates the confirmed state; the
previous value and progress stay visible through GET /backfill and
GET /metrics.
"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
import time

import core

STATE_VERSION = 1


class SwitchoverChanged(core.QueryError):
    """The switchover was edited while a backfill read was in flight."""

    error = "switchover_changed"
    http_status = 409


class StatePersistenceError(core.QueryError):
    """The confirmed state could not be written to disk."""

    error = "state_persist_failed"
    http_status = 500


def format_number(value: float) -> str:
    """Render integral floats without a trailing .0 (for metrics)."""
    f = float(value)
    return str(int(f)) if f.is_integer() else repr(f)


class BackfillStateStore:
    """Thread-safe holder for the confirmed total + progress.

    The two values are committed under one lock, so readers (including
    /metrics) can never observe a new total with an old progress or vice
    versa. When a state file is configured it is replaced atomically
    before the in-memory state changes, so a crash cannot expose a value
    that was not persisted, and a restart resumes from the same point.
    """

    def __init__(self, path, initial_start, metric, labels):
        self._lock = threading.Lock()
        self._path = path or None
        self._initial_start = float(initial_start)
        self._metric = metric
        self._labels = labels
        self._state = self._fresh_state()
        self.loaded_from_disk = False
        if self._path:
            self._load()

    def _fresh_state(self) -> dict:
        return {
            "initial": self._initial_start,
            "progress": self._initial_start,
            "total": 0.0,
            "resets": 0,
            "last_target": None,
            "last_success": None,
            "metric": self._metric,
            "labels": self._labels,
            "selector": core.build_selector(self._metric, self._labels),
        }

    def snapshot(self) -> dict:
        with self._lock:
            return dict(self._state)

    def commit(self, increment: float, resets: int, progress: float,
               target: float, now: float | None = None) -> dict:
        """Advance total and progress together; return the new snapshot."""
        with self._lock:
            if float(progress) < float(self._state["progress"]):
                raise ValueError("backfill progress must not move backwards")
            new_state = dict(self._state)
            new_state["total"] = float(self._state["total"]) + float(increment)
            new_state["resets"] = int(self._state["resets"]) + int(resets)
            new_state["progress"] = float(progress)
            new_state["last_target"] = float(target)
            new_state["last_success"] = float(
                time.time() if now is None else now
            )
            # Persist first: if this raises, self._state is untouched.
            if self._path:
                self._persist(new_state)
            self._state = new_state
            return dict(new_state)

    # --- persistence -------------------------------------------------

    def _persist(self, state: dict) -> None:
        doc = {"version": STATE_VERSION, **state}
        tmp_path = None
        try:
            directory = os.path.dirname(os.path.abspath(self._path))
            os.makedirs(directory, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(
                prefix=".backfill-", suffix=".tmp", dir=directory
            )
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(doc, fh, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, self._path)
        except OSError as exc:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
            raise StatePersistenceError(
                f"cannot persist backfill state to {self._path}: {exc}"
            ) from exc

    def _load(self) -> None:
        try:
            with open(self._path, "r", encoding="utf-8") as fh:
                doc = json.load(fh)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as exc:
            print(
                f"warning: ignoring unreadable backfill state "
                f"{self._path}: {exc}",
                flush=True,
            )
            return

        if not isinstance(doc, dict) or doc.get("version") != STATE_VERSION:
            print(
                f"warning: ignoring backfill state {self._path} with "
                f"unsupported version",
                flush=True,
            )
            return
        if (
            float(doc.get("initial", float("nan"))) != self._initial_start
            or doc.get("metric") != self._metric
            or doc.get("labels") != self._labels
        ):
            print(
                f"warning: backfill state {self._path} was written for a "
                f"different initial instant / selector; starting from zero",
                flush=True,
            )
            return
        try:
            progress = float(doc["progress"])
            state = {
                "initial": self._initial_start,
                "progress": progress,
                "total": float(doc["total"]),
                "resets": int(doc["resets"]),
                "last_target": (
                    None if doc.get("last_target") is None
                    else float(doc["last_target"])
                ),
                "last_success": (
                    None if doc.get("last_success") is None
                    else float(doc["last_success"])
                ),
                "metric": self._metric,
                "labels": self._labels,
                "selector": core.build_selector(self._metric, self._labels),
            }
            if progress < self._initial_start:
                raise ValueError("progress precedes initial instant")
        except (KeyError, TypeError, ValueError) as exc:
            print(
                f"warning: ignoring malformed backfill state "
                f"{self._path}: {exc}",
                flush=True,
            )
            return
        self._state = state
        self.loaded_from_disk = True


class BackfillService:
    """Serialises backfill attempts and commits confirmed increments.

    At most one attempt reads shards at a time, so two concurrent calls
    can never both count the same (progress, target] segment. The
    switchover instant is snapshotted with its revision; the commit is
    guarded by that revision, so any edit during the read - even one that
    later restores the original value - rolls this attempt back.
    """

    def __init__(self, state: BackfillStateStore, switchover, lookback: float):
        self._state = state
        self._switchover = switchover
        self._lookback = float(lookback)
        self._lock = asyncio.Lock()
        self._active = 0

    @property
    def in_progress(self) -> bool:
        return self._active > 0

    async def backfill(self, target: float, fetcher) -> dict:
        initial = self._state.snapshot()["initial"]
        if target < initial:
            raise core.InvalidRequest(
                f"target {core.rfc3339(target)} precedes the configured "
                f"initial instant {core.rfc3339(initial)}"
            )

        # Acceptance-time snapshot: a revision bump while this request is
        # queued (or reading) means a duty officer edited the switchover,
        # so this attempt must not commit.
        switchover, revision = self._switchover.snapshot_with_revision()

        self._active += 1
        try:
            async with self._lock:
                current = self._state.snapshot()
                if target <= current["progress"]:
                    return {
                        "already_covered": True,
                        "target": target,
                        "from_progress": current["progress"],
                        "increment": 0.0,
                        "resets_added": 0,
                        "switchover": switchover,
                        "confirmed": current,
                    }

                # Exactly the /query calculation, but over
                # (confirmed progress, target].
                result = await core.execute_query(
                    current["progress"],
                    target,
                    current["selector"],
                    switchover,
                    self._lookback,
                    fetcher,
                )

                def apply() -> None:
                    self._state.commit(
                        increment=result["total"],
                        resets=result["resets"],
                        progress=target,
                        target=target,
                    )

                if not self._switchover.commit_if_revision(revision, apply):
                    now_switchover = self._switchover.snapshot()
                    raise SwitchoverChanged(
                        f"switchover was edited while backfilling "
                        f"{core.rfc3339(current['progress'])}.."
                        f"{core.rfc3339(target)} (started with "
                        f"{core.rfc3339(switchover)}, now "
                        f"{core.rfc3339(now_switchover)}); this attempt "
                        f"was rolled back, confirmed result kept"
                    )

                return {
                    "already_covered": False,
                    "target": target,
                    "from_progress": current["progress"],
                    "increment": result["total"],
                    "resets_added": result["resets"],
                    "switchover": switchover,
                    "confirmed": self._state.snapshot(),
                }
        finally:
            self._active -= 1


def render_metrics(state: dict, in_progress: bool = False) -> str:
    """Prometheus text exposition of the confirmed total and progress."""
    last_success = state.get("last_success")
    lines = [
        "# HELP gateway_backfill_requests_total Confirmed cumulative "
        "increase of the gateway request counter since the initial instant.",
        "# TYPE gateway_backfill_requests_total counter",
        f"gateway_backfill_requests_total {format_number(state['total'])}",
        "# HELP gateway_backfill_progress_timestamp_seconds Confirmed "
        "backfill progress (unix seconds); samples after this instant are "
        "not yet counted.",
        "# TYPE gateway_backfill_progress_timestamp_seconds gauge",
        "gateway_backfill_progress_timestamp_seconds "
        f"{format_number(state['progress'])}",
        "# HELP gateway_backfill_initial_timestamp_seconds Configured "
        "initial instant from which counting starts at zero.",
        "# TYPE gateway_backfill_initial_timestamp_seconds gauge",
        "gateway_backfill_initial_timestamp_seconds "
        f"{format_number(state['initial'])}",
        "# HELP gateway_backfill_resets_total Confirmed counter resets "
        "counted so far.",
        "# TYPE gateway_backfill_resets_total counter",
        f"gateway_backfill_resets_total {int(state['resets'])}",
        "# HELP gateway_backfill_last_success_timestamp_seconds When the "
        "confirmed state last advanced (0 = never).",
        "# TYPE gateway_backfill_last_success_timestamp_seconds gauge",
        "gateway_backfill_last_success_timestamp_seconds "
        f"{format_number(0 if last_success is None else last_success)}",
        "# HELP gateway_backfill_in_progress 1 while a backfill attempt is "
        "running or queued.",
        "# TYPE gateway_backfill_in_progress gauge",
        f"gateway_backfill_in_progress {1 if in_progress else 0}",
    ]
    return "\n".join(lines) + "\n"
