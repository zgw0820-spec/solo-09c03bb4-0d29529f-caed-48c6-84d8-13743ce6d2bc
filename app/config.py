"""Runtime configuration.

Shard URLs etc. come from the environment. The switchover instant is
mutable at runtime via PUT /config/switchover; query handlers copy it
once at acceptance time, so in-flight queries keep the value they
started with.
"""
from __future__ import annotations

import os
import threading

import core


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


class Settings:
    def __init__(self) -> None:
        self.old_shard_url = os.environ.get("PROM_OLD_URL", "http://localhost:9101")
        self.new_shard_url = os.environ.get("PROM_NEW_URL", "http://localhost:9102")
        self.baseline_lookback = _env_float("BASELINE_LOOKBACK_SECONDS", 300.0)
        self.http_timeout = _env_float("HTTP_TIMEOUT_SECONDS", 5.0)
        # initial instant of the accumulated request count (backfill API)
        self.initial = core.parse_time(os.environ.get("INITIAL_TIME", "0"))
        self.metric = os.environ.get("METRIC", "http_requests_total")
        self.labels = os.environ.get("LABELS") or None
        # empty/unset -> confirmed state is kept in memory only
        self.state_file = os.environ.get("STATE_FILE") or None


class SwitchoverStore:
    """Holds the current switchover instant (unix seconds) and a revision.

    The revision is bumped on *every* update, including one that restores
    a previous value, so an in-flight backfill that started before the
    edit can tell it was "touched" even when the instant looks unchanged
    afterwards.
    """

    def __init__(self, initial: float) -> None:
        self._lock = threading.Lock()
        self._value = float(initial)
        self._revision = 0

    def snapshot(self) -> float:
        with self._lock:
            return self._value

    def snapshot_with_revision(self) -> tuple[float, int]:
        with self._lock:
            return self._value, self._revision

    def update(self, value: float):
        with self._lock:
            old = self._value
            self._value = float(value)
            self._revision += 1
            return old, self._value

    def commit_if_revision(self, revision: int, apply) -> bool:
        """Run `apply` only if no update happened since `revision`.

        The switchover lock is held across `apply`, so an update cannot
        slip in between the revision check and the commit. Returns False
        (without applying) when the revision moved.
        """
        with self._lock:
            if self._revision != revision:
                return False
            apply()
            return True


def load_initial_switchover() -> float:
    raw = os.environ.get("SWITCHOVER", "0")
    return core.parse_time(raw)
