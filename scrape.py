"""Real /metrics scrape controller with start / pause / one-shot.

A scrape is a genuine HTTP GET to the Flask ``/metrics`` URL (default: the
app's own loopback address).  The server renders one snapshot per response, so
the roster and all counts embedded in a captured document come from the same
point in time.  The manager only parses that single response body; it never
joins it with a second API read.

The background loop can be started and paused from the web UI / API.  While the
loop is running, reporting and roster swaps proceed normally; each iteration
independently captures a fresh consistent snapshot.
"""

from __future__ import annotations

import re
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timezone
from typing import Any

try:  # prometheus-client is a declared dependency; keep import defensive.
    from prometheus_client.parser import text_string_to_metric_families

    HAVE_PROM_PARSER = True
except Exception:  # pragma: no cover - only for stripped-down environments
    HAVE_PROM_PARSER = False

# How many scrape records (successes and failures) the in-memory ledger keeps.
HISTORY_LIMIT = 30

# /metrics answers with X-Snapshot-Id: snap-<n>, where n is the store's
# monotonic per-process snapshot counter.  It identifies the real sampling
# order even when scrape responses arrive out of order.
_SNAP_ID_RE = re.compile(r"^snap-(\d+)$")


def parse_exposition(raw: str) -> dict[str, Any]:
    """Parse the exposition body into the small summary the UI needs."""
    parsed: dict[str, Any] = {
        "parser_available": HAVE_PROM_PARSER,
        "site_requests": None,
        "site_5xx": None,
        "roster_generation": None,
        "roster_size": None,
        "snapshot_timestamp": None,
        "routes": [],
        "samples": [],
    }
    if not HAVE_PROM_PARSER:
        return parsed

    for family in text_string_to_metric_families(raw):
        for sample in family.samples:
            labels = dict(sample.labels)
            parsed["samples"].append(
                {"name": sample.name, "labels": labels, "value": sample.value}
            )
            if sample.name == "gateway_site_requests_total" and not labels:
                parsed["site_requests"] = sample.value
            elif sample.name == "gateway_site_5xx_total" and not labels:
                parsed["site_5xx"] = sample.value
            elif sample.name == "gateway_roster_generation":
                parsed["roster_generation"] = int(sample.value)
            elif sample.name == "gateway_roster_size":
                parsed["roster_size"] = int(sample.value)
            elif sample.name == "gateway_snapshot_timestamp_seconds":
                parsed["snapshot_timestamp"] = sample.value
            elif sample.name == "gateway_route_requests_total":
                parsed["routes"].append(
                    {
                        "route": labels.get("route"),
                        "route_seq": int(labels.get("route_seq", "0")),
                        "requests": sample.value,
                        "5xx": None,
                    }
                )
            elif sample.name == "gateway_route_5xx_total":
                for route in parsed["routes"]:
                    if (
                        route["route"] == labels.get("route")
                        and route["route_seq"]
                        == int(labels.get("route_seq", "0"))
                    ):
                        route["5xx"] = sample.value
    return parsed


def snapshot_order_key(result: dict[str, Any]) -> tuple[int, float, int] | None:
    """Ordering key for the *sampling order* of a successful scrape.

    Responses of two concurrently running scrapes may complete in any order,
    so result ``id`` (start order) and completion time cannot decide which
    snapshot is newer.  The /metrics ``X-Snapshot-Id`` header (``snap-<n>``)
    carries the store's monotonic snapshot counter and therefore reflects the
    real sampling order; the snapshot timestamp and finally the scrape id are
    only fallbacks for headers a non-conforming target might omit.

    Returns ``None`` for failed scrapes, which never carry a snapshot.
    """
    if not result.get("ok"):
        return None
    snap_id = result.get("snapshot_id")
    if isinstance(snap_id, str):
        match = _SNAP_ID_RE.match(snap_id)
        if match:
            return (0, float(int(match.group(1))), 0)
    parsed = result.get("parsed") or {}
    ts = parsed.get("snapshot_timestamp")
    if isinstance(ts, (int, float)):
        return (1, float(ts), 0)
    return (2, 0.0, int(result.get("id", 0)))


def summarize_result(result: dict[str, Any]) -> dict[str, Any]:
    parsed = result.get("parsed") or {}
    key = snapshot_order_key(result)
    snapshot_seq = int(key[1]) if key is not None and key[0] == 0 else None
    return {
        "id": result["id"],
        "started_at": result["started_at"],
        "ok": result["ok"],
        "http_status": result.get("http_status"),
        "duration_ms": result.get("duration_ms"),
        "snapshot_id": result.get("snapshot_id"),
        "snapshot_seq": snapshot_seq,
        "roster_generation": (
            parsed.get("roster_generation")
            if parsed.get("roster_generation") is not None
            else result.get("roster_generation_header")
        ),
        "roster_size": parsed.get("roster_size"),
        "site_requests": parsed.get("site_requests"),
        "site_5xx": parsed.get("site_5xx"),
        "routes": parsed.get("routes", []),
        "error": result.get("error"),
    }


class ScrapeManager:
    def __init__(self, url: str, interval: float = 2.0, timeout: float = 5.0):
        self.url = url
        self.interval = interval
        self.timeout = timeout
        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._running = threading.Event()  # set => background loop may scrape
        self._seq = 0
        # id -> full record (successes and failures).  Keyed storage makes
        # detail lookups independent of out-of-order completion; the deque of
        # ids enforces the HISTORY_LIMIT retention window.
        self.results_by_id: dict[int, dict[str, Any]] = {}
        self._result_ids: deque[int] = deque(maxlen=HISTORY_LIMIT)
        # Most recently *completed* attempt of either kind (by completion
        # order).  Failures show up here so the UI can explain why a scrape
        # failed, but they never replace the last good snapshot.
        self.latest_attempt: dict[str, Any] | None = None
        # Newest *successful* snapshot according to the real /metrics sampling
        # order (see snapshot_order_key), not response arrival order.  A late
        # response carrying an older snapshot can never roll this backwards.
        # The reference is retained even if the record later ages out of the
        # 30-entry history window (e.g. many failures afterwards): the "latest"
        # panel must keep showing the last good snapshot regardless of history.
        self.latest_success: dict[str, Any] | None = None
        self._latest_success_key: tuple[int, float, int] | None = None

    # ------------------------------------------------------------------ #
    # Control
    # ------------------------------------------------------------------ #

    def start(self, interval: float | int | None = None) -> dict[str, Any]:
        with self._lock:
            if interval is not None:
                interval_value = float(interval)
                if not 0.2 <= interval_value <= 300:
                    raise ValueError("抓取间隔需在 0.2 ~ 300 秒之间")
                self.interval = interval_value
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._run_loop,
                    name="metrics-real-scraper",
                    daemon=True,
                )
                self._thread.start()
            self._running.set()
            return self.status_locked()

    def pause(self) -> dict[str, Any]:
        with self._lock:
            self._running.clear()
            return self.status_locked()

    def status(self) -> dict[str, Any]:
        with self._lock:
            return self.status_locked()

    def status_locked(self) -> dict[str, Any]:
        thread_alive = self._thread is not None and self._thread.is_alive()
        has_any_record = bool(self._result_ids)
        if thread_alive and self._running.is_set():
            state = "running"
        elif thread_alive:
            state = "paused"
        elif has_any_record:
            state = "paused"  # one-shot / never started loop, last capture kept
        else:
            state = "idle"
        return {
            "state": state,
            "url": self.url,
            "interval": self.interval,
            "timeout": self.timeout,
            "thread_alive": thread_alive,
            # Newest completed attempt, including failures (completion order).
            "latest_attempt": self.latest_attempt,
            # Newest successful snapshot by real /metrics sampling order.
            "latest_success": self.latest_success,
            # Backwards-compatible alias: the dashboard's "latest" column is
            # the newest successful snapshot and must survive failures.
            "latest": self.latest_success,
            "history": self.history_summaries_locked(),
        }

    def get_result(self, result_id: int) -> dict[str, Any] | None:
        with self._lock:
            return self.results_by_id.get(result_id)

    def history_summaries(self) -> list[dict[str, Any]]:
        with self._lock:
            return self.history_summaries_locked()

    def history_summaries_locked(self) -> list[dict[str, Any]]:
        # id order = start order, which is also the natural record numbering;
        # newest first, independent of when each HTTP response arrived.
        return [
            summarize_result(self.results_by_id[rid])
            for rid in sorted(self._result_ids, reverse=True)
        ]

    def shutdown(self) -> None:
        self._stop.set()
        self._running.set()

    # ------------------------------------------------------------------ #
    # Background loop
    # ------------------------------------------------------------------ #

    def _run_loop(self) -> None:
        while not self._stop.is_set():
            # Block here while paused; pause takes effect between scrapes.
            while not self._running.is_set():
                if self._stop.wait(0.2):
                    return
            try:
                self.scrape_once()
            except Exception as exc:  # defensive: loop must survive
                # scrape_once already records ordinary failures; this is a
                # backstop for anything escaping it.  It must not touch the
                # last good snapshot either.
                self._record_error(exc)
            if self._stop.wait(self.interval):
                return

    def _record_error(self, exc: Exception) -> None:
        with self._lock:
            self._seq += 1
            result = {
                "id": self._seq,
                "started_at": datetime.now(timezone.utc).isoformat(),
                "url": self.url,
                "ok": False,
                "error": f"{type(exc).__name__}: {exc}",
            }
            self._store_result_locked(result)

    def _store_result_locked(self, result: dict[str, Any]) -> None:
        """Book one finished attempt without ever rolling state backwards.

        * Every attempt (success or failure) is appended to the numbered
          history and becomes ``latest_attempt``.
        * Only a successful snapshot whose /metrics sampling order is newer
          than the current one replaces ``latest_success``; a late response
          carrying an older snapshot is retained in history but cannot roll
          the "latest" column back.
        * Failed attempts never replace ``latest_success``, so the last good
          snapshot stays viewable while the failure reason is still recorded.
        """
        rid = result["id"]
        # Defensive: ids are allocated under the lock and are unique.
        if rid not in self.results_by_id:
            self._result_ids.append(rid)
        self.results_by_id[rid] = result
        # The id deque has maxlen=HISTORY_LIMIT: once it is full, each append
        # silently drops the oldest id from the left.  Drop the matching record
        # too so the detail store cannot grow without bound.
        if len(self.results_by_id) > HISTORY_LIMIT:
            kept = set(self._result_ids)
            for old_id in list(self.results_by_id):
                if old_id not in kept:
                    del self.results_by_id[old_id]
        self.latest_attempt = result

        if result.get("ok"):
            key = snapshot_order_key(result)
            if key is not None and (
                self._latest_success_key is None or key > self._latest_success_key
            ):
                self.latest_success = result
                self._latest_success_key = key

    # ------------------------------------------------------------------ #
    # One real scrape
    # ------------------------------------------------------------------ #

    def scrape_once(self) -> dict[str, Any]:
        """Perform one genuine HTTP GET of /metrics and book the attempt.

        The network call itself runs outside the manager lock so concurrent
        scrapes (manual vs background loop) can overlap; only id allocation
        and the final bookkeeping are serialized.  Every attempt returns its
        own result object, is filed under its own numeric id, and is recorded
        exactly once.  Failures are recorded as failed attempts but never
        overwrite the newest successful snapshot.
        """
        with self._lock:
            self._seq += 1
            result_id = self._seq
        started_at = datetime.now(timezone.utc).isoformat()
        started_monotonic = time.monotonic()
        result: dict[str, Any] = {
            "id": result_id,
            "started_at": started_at,
            "url": self.url,
            "ok": False,
        }
        try:
            request = urllib.request.Request(
                self.url,
                headers={
                    "User-Agent": "gateway-metrics-scraper/1.0",
                    "Accept": "text/plain; version=0.0.4",
                },
            )
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                status_code = getattr(response, "status", None) or response.getcode()
                raw = response.read().decode("utf-8", errors="replace")
                response_headers = {k: v for k, v in response.headers.items()}
            parsed = parse_exposition(raw)
            result.update(
                ok=True,
                http_status=status_code,
                duration_ms=round((time.monotonic() - started_monotonic) * 1000, 2),
                snapshot_id=response_headers.get("X-Snapshot-Id"),
                roster_generation_header=response_headers.get(
                    "X-Roster-Generation"
                ),
                snapshot_time_header=response_headers.get("X-Snapshot-Time"),
                raw=raw,
                parsed=parsed,
            )
        except Exception as exc:
            # URLError/OSError/ValueError cover connection refusals, timeouts,
            # bad responses; catch broadly so an unexpected error still becomes
            # a recorded failed attempt rather than a 500 on the caller.
            result.update(
                duration_ms=round((time.monotonic() - started_monotonic) * 1000, 2),
                error=f"{type(exc).__name__}: {exc}",
            )

        with self._lock:
            self._store_result_locked(result)
        return result
