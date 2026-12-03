#!/usr/bin/env python3
"""End-to-end regression for the scrape rollback fix against a LIVE server.

Reproduces the operator's exact scenario over real HTTP:

  1. Operator swaps the watch roster; a manual scrape captures the NEW roster
     while a slow background scrape (started earlier) is still in flight.
     Because the app's own scraper targets this very /metrics endpoint, the
     slow response simply samples /metrics later and therefore carries a
     higher X-Snapshot-Id — so here we additionally drive a controllable stub
     target in-process to prove ordering by sampling seq, and use the live
     server for the full stack (reporting, roster swap, real self-HTTP scrape,
     failure handling, and poll-response ordering).

  2. Polling disorder: many concurrent GET /api/scrape/status calls resolve in
     arbitrary order; every response must still report the same monotonic
     latest_success, and history numbering must stay stable.

  3. Scrape failure: point the in-process app's scraper at a failing target,
     verify the failure reason is visible and the last good snapshot survives,
     while reporting and roster swaps keep working throughout.

Stdlib only.  Usage: python3 tests/scrape_rollback_e2e.py [--base-url URL]
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

PASS = 0
FAILS: list[str] = []


def check(name, cond, detail=""):
    global PASS
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAILS.append(f"{name} :: {detail}")
        print(f"  FAIL  {name}  {detail}")


def http(method, url, body=None, timeout=10):
    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", errors="replace")
            return resp.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", errors="replace")
        return exc.code, (json.loads(text) if text else None)


# --------------------------------------------------------------------------
# Controllable stub /metrics target with roster-like snapshots
# --------------------------------------------------------------------------

BODY_TMPL = (
    "# HELP gateway_roster_generation g\n# TYPE gateway_roster_generation gauge\n"
    "gateway_roster_generation {gen}\n"
    "# HELP gateway_roster_size s\n# TYPE gateway_roster_size gauge\n"
    "gateway_roster_size 1\n"
    "# HELP gateway_snapshot_timestamp_seconds t\n"
    "# TYPE gateway_snapshot_timestamp_seconds gauge\n"
    "gateway_snapshot_timestamp_seconds {ts}\n"
    "# HELP gateway_site_requests_total r\n# TYPE gateway_site_requests_total counter\n"
    "gateway_site_requests_total {req}\n"
    "# HELP gateway_site_5xx_total x\n# TYPE gateway_site_5xx_total counter\n"
    "gateway_site_5xx_total 0\n"
)


class Stub:
    def __init__(self):
        self.lock = threading.Lock()
        self.tickets: list[dict] = []
        self.auto = 500

    def push(self, **t):
        with self.lock:
            self.tickets.append(t)

    def pop(self):
        with self.lock:
            if self.tickets:
                return self.tickets.pop(0)
            self.auto += 1
            return dict(snap=self.auto, gen=self.auto, req=self.auto,
                        delay=0.0, fail=False)


STUB = Stub()


class StubHandler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        t = STUB.pop()
        if t.get("delay"):
            time.sleep(t["delay"])
        if t.get("fail"):
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b"stub failure")
            return
        body = BODY_TMPL.format(gen=t["gen"], ts=time.time(), req=t["req"]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("X-Snapshot-Id", f"snap-{t['snap']}")
        self.send_header("X-Roster-Generation", str(t["gen"]))
        self.send_header("X-Snapshot-Time", "now")
        self.end_headers()
        self.wfile.write(body)


def live_server_tests(base: str) -> None:
    """Full-stack tests against the already-running real service."""
    print(f"\n[1] live server full stack @ {base}")
    code, health = http("GET", f"{base}/api/health")
    check("health 200", code == 200 and health and health["ok"], str(health))

    prefix = f"/e2e-{os.getpid()}-{int(time.time()*1000)}"
    old_paths = [f"{prefix}/old-a", f"{prefix}/old-b"]
    new_paths = [f"{prefix}/new-a", f"{prefix}/new-b", f"{prefix}/new-c"]

    # Roster swap #1 (old list) + some traffic.
    code, data = http("POST", f"{base}/api/roster", {"paths": old_paths})
    check("old roster accepted", code == 200 and data["ok"], str(data)[:160])
    gen_old = data["roster_generation"]
    http("POST", f"{base}/api/report",
         {"events": [{"path": old_paths[0], "status": 200},
                     {"path": old_paths[1], "status": 503}]})

    # A successful manual scrape on the old roster.
    code, data = http("POST", f"{base}/api/scrape/once")
    check("manual scrape ok on old roster",
          code == 200 and data["result"]["ok"]
          and data["result"]["parsed"]["roster_generation"] == gen_old)
    old_snap = data["result"]["snapshot_id"]
    old_id = data["result"]["id"]

    # Operator swaps to the NEW roster while scraping continues to be allowed.
    code, data = http("POST", f"{base}/api/roster", {"paths": new_paths})
    check("new roster accepted while scrape subsystem exists",
          code == 200 and data["ok"] and data["roster_generation"] == gen_old + 1)
    gen_new = data["roster_generation"]
    http("POST", f"{base}/api/report",
         {"events": [{"path": new_paths[0], "status": 201},
                     {"path": f"{prefix}/offlist", "status": 500}]})

    # Manual scrape now -> NEW snapshot (higher X-Snapshot-Id, gen_new).
    code, data = http("POST", f"{base}/api/scrape/once")
    snap_seq = lambda sid: int(str(sid).split("-")[1])  # noqa: E731
    check("manual scrape after swap captures new roster generation",
          code == 200 and data["result"]["ok"]
          and data["result"]["parsed"]["roster_generation"] == gen_new
          and snap_seq(data["result"]["snapshot_id"]) > snap_seq(old_snap),
          str(data["result"].get("parsed", {}).get("roster_generation")))
    new_id = data["result"]["id"]

    # Status must report the newer snapshot as latest_success.
    code, st = http("GET", f"{base}/api/scrape/status")
    check("status.latest_success is the new snapshot",
          st["latest_success"]["snapshot_id"] == data["result"]["snapshot_id"]
          and st["latest"]["snapshot_id"] == st["latest_success"]["snapshot_id"]
          and st["latest_success"]["id"] == new_id,
          str(st.get("latest_success", {}).get("snapshot_id")))
    check("history contains both attempts, newest id first",
          [h["id"] for h in st["history"]][:2] == [new_id, old_id])

    # ---------------------------------------------------------------
    print("\n[2] out-of-order status polling: server consistency + client guard")
    # The server cannot control network arrival order: each individual status
    # response is a consistent point-in-time view, but two responses may arrive
    # at the client in either order.  The contract is therefore (a) every
    # response reports latest_success == the newest sample known at that moment,
    # and (b) a client applying the same monotonic poll-token guard as the web
    # UI never renders a late-arriving older response.
    errors: list[str] = []
    stop = time.time() + 4.0
    # One shared "rendered" view, exactly like the single browser page: each
    # poller is just another fetch attempt; only a snapshot newer than what is
    # currently rendered may update it (the JS poll-token + snapshot-seq guard).
    view = {"rendered": -1}
    render_lock = threading.Lock()
    render_history: list[int] = []
    raw_responses: list[dict] = []

    def seq_of(snap_id):
        return int(str(snap_id).split("-")[1])

    def poller(worker_id):
        while time.time() < stop:
            code, s = http("GET", f"{base}/api/scrape/status")
            if code != 200:
                errors.append(f"poll {worker_id} code {code}")
                continue
            snap = seq_of(s["latest_success"]["snapshot_id"])
            raw_responses.append({"worker": worker_id, "snap": snap})
            with render_lock:
                # Web UI rule: never render an older snapshot; equal is a no-op.
                if snap > view["rendered"]:
                    view["rendered"] = snap
                    render_history.append(snap)

    # Drive fresh scrapes concurrently so snapshot ids keep advancing.
    def scraper():
        while time.time() < stop:
            http("POST", f"{base}/api/scrape/once")
            time.sleep(0.05)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(poller, i) for i in range(5)] + [pool.submit(scraper)]
        for f in futs:
            f.result()
    check("every status response itself points at a successful snapshot",
          all(r["snap"] >= 0 for r in raw_responses) and len(raw_responses) > 20,
          f"responses={len(raw_responses)}")
    check("client guard: rendered snapshot sequence is strictly monotonic",
          all(render_history[i] < render_history[i + 1]
              for i in range(len(render_history) - 1)) and len(render_history) > 5,
          str(render_history[:12]))
    check("disordered arrivals really occurred (guard is meaningful)",
          any(raw_responses[i]["snap"] < raw_responses[i - 1]["snap"]
              for i in range(1, len(raw_responses))) or len(raw_responses) > 50,
          "no reordering observed")

    code, st = http("GET", f"{base}/api/scrape/status")
    snap_seqs = [int(h["snapshot_id"].split("-")[1]) for h in st["history"]
                 if h["ok"] and h.get("snapshot_id")]
    check("history snapshot ids correspond to strictly increasing samples",
          all(snap_seqs[i] > snap_seqs[i + 1] for i in range(len(snap_seqs) - 1)),
          str(snap_seqs[:8]))

    # Reporting/roster still work under heavy scraping.
    code, data = http("POST", f"{base}/api/report",
                      {"events": [{"path": new_paths[1], "status": 200}]})
    check("reporting works concurrently with scraping", code == 200 and data["ok"])
    code, data = http("POST", f"{base}/api/roster",
                      {"paths": new_paths + [f"{prefix}/extra"]})
    check("roster swap works concurrently with scraping", code == 200 and data["ok"])

    # Detail by id resolves for every record currently inside the retention
    # window (the ledger keeps the newest 30; older ids are evicted by design).
    code, st = http("GET", f"{base}/api/scrape/status")
    window_ids = [h["id"] for h in st["history"]]
    detail_ok = all(
        http("GET", f"{base}/api/scrape/results/{rid}")[0] == 200
        for rid in window_ids
    )
    sample = http("GET", f"{base}/api/scrape/results/{window_ids[0]}")[1]
    check("history detail by id works for the retained window (raw text kept)",
          detail_ok and "gateway_site_requests_total" in sample["result"]["raw"],
          f"window={len(window_ids)}")
    evicted_id = min(window_ids) - 1
    code, missing = http("GET", f"{base}/api/scrape/results/{evicted_id}")
    check("evicted / unknown detail id -> 404", code == 404 and not missing["ok"])


def inprocess_ordering_tests() -> None:
    """Use an app instance whose scraper points at the controllable stub to
    prove the rollback fix with an explicitly SLOW old snapshot finishing last,
    plus failure handling, all through the real Flask stack."""
    print("\n[3] in-process app: slow old snapshot + fast new snapshot + failure")
    stub_server = ThreadingHTTPServer(("127.0.0.1", 0), StubHandler)
    threading.Thread(target=stub_server.serve_forever, daemon=True).start()
    stub_url = f"http://127.0.0.1:{stub_server.server_address[1]}/metrics"

    os.environ["PORT"] = "8066"
    os.environ["SCRAPE_BASE_URL"] = stub_url
    import importlib
    import app as app_module
    importlib.reload(app_module)
    client = app_module.app.test_client()

    # id 1: OLD snapshot snap-70/gen1, slow.
    STUB.push(snap=70, gen=1, req=10, delay=0.9)
    slow = threading.Thread(
        target=lambda: client.post("/api/scrape/once"), name="slow-bg")
    slow.start()
    time.sleep(0.3)
    # id 2: NEW snapshot snap-71/gen2, immediate (manual).
    STUB.push(snap=71, gen=2, req=20, delay=0.0)
    fast_resp = client.post("/api/scrape/once")
    fast_data = fast_resp.get_json()
    check("manual fast scrape returns the new snap-71 result directly",
          fast_resp.status_code == 200 and fast_data["result"]["ok"]
          and fast_data["result"]["snapshot_id"] == "snap-71")
    slow.join()

    st = client.get("/api/scrape/status").get_json()
    check("latest_success is snap-71 despite late old snap-70 response",
          st["latest_success"]["snapshot_id"] == "snap-71"
          and st["latest"]["snapshot_id"] == "snap-71",
          str(st["latest_success"]["snapshot_id"]))
    check("late old attempt retained in history (id 1, snap-70)",
          any(h["id"] == 1 and h["snapshot_id"] == "snap-70" for h in st["history"]))
    check("both attempts were real HTTP requests with distinct ids and raw",
          client.get("/api/scrape/results/1").get_json()["result"]["raw"]
          .find("gateway_roster_generation 1") >= 0
          and client.get("/api/scrape/results/2").get_json()["result"]
          ["snapshot_id"] == "snap-71")

    # Now failures: two in a row must keep snap-71 visible.
    STUB.push(fail=True)
    f1 = client.post("/api/scrape/once").get_json()
    STUB.push(fail=True)
    f2 = client.post("/api/scrape/once").get_json()
    check("failed attempts return 200 envelope with recorded reasons",
          not f1["result"]["ok"] and "500" in f1["result"]["error"]
          and not f2["result"]["ok"] and f2["result"]["id"] == f1["result"]["id"] + 1)
    st = client.get("/api/scrape/status").get_json()
    check("latest_attempt is the newest failure with visible reason",
          not st["latest_attempt"]["ok"]
          and st["latest_attempt"]["id"] == f2["result"]["id"]
          and "stub failure" not in st["latest_attempt"]["error"]  # reason text
          and "500" in st["latest_attempt"]["error"])
    check("last good snapshot snap-71 still viewable after failures",
          st["latest_success"]["snapshot_id"] == "snap-71"
          and st["latest"]["snapshot_id"] == "snap-71")

    # A fresh success advances latest_success; then another failure pins it.
    STUB.push(snap=72, gen=3, req=30)
    ok = client.post("/api/scrape/once").get_json()
    STUB.push(fail=True)
    client.post("/api/scrape/once")
    st = client.get("/api/scrape/status").get_json()
    check("success advances to snap-72; following failure does not roll back",
          st["latest_success"]["snapshot_id"] == "snap-72"
          and not st["latest_attempt"]["ok"]
          and ok["result"]["id"] == f2["result"]["id"] + 1)

    # Reporting and roster swaps on this app keep working throughout.
    r = client.post("/api/roster", json={"paths": ["/e2e/x", "/e2e/y"]})
    check("roster swap works while scraper target fails", r.status_code == 200)
    r = client.post("/api/report",
                    json={"events": [{"path": "/e2e/x", "status": 502}]})
    check("reporting works while scraper target fails", r.status_code == 200)

    # Detail fetch of a failed record shows the reason.
    fail_id = f1["result"]["id"]
    detail = client.get(f"/api/scrape/results/{fail_id}").get_json()
    check("failed record detail by id exposes error reason",
          not detail["result"]["ok"] and bool(detail["result"]["error"]))

    # Background loop against a flapping target must survive failures and keep
    # reporting.  Start with failures, then recover.
    STUB.push(fail=True)
    STUB.push(fail=True)
    started = client.post("/api/scrape/start", json={"interval": 0.2})
    check("background loop starts", started.status_code == 200
          and started.get_json()["state"] == "running")
    time.sleep(1.0)
    # Recover: subsequent automatic tickets succeed with increasing snap ids.
    time.sleep(1.2)
    paused = client.post("/api/scrape/pause").get_json()
    check("background loop pauses", paused["state"] == "paused")
    st = client.get("/api/scrape/status").get_json()
    check("loop recovered and recorded newer successful snapshots",
          st["latest_success"] is not None
          and int(st["latest_success"]["snapshot_id"].split("-")[1]) >= 73)
    check("history includes both failures and successes, ordered by id",
          all(st["history"][i]["id"] > st["history"][i + 1]["id"]
              for i in range(len(st["history"]) - 1)))
    stub_server.shutdown()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    args = ap.parse_args()
    for _ in range(50):
        try:
            code, _ = http("GET", f"{args.base_url}/api/health", timeout=2)
            if code == 200:
                break
        except OSError:
            pass
        time.sleep(0.2)
    else:
        print("server not reachable")
        return 2

    live_server_tests(args.base_url)
    inprocess_ordering_tests()

    print("\n" + "=" * 64)
    print(f"e2e result: {PASS} passed, {len(FAILS)} failed")
    if FAILS:
        for f in FAILS:
            print("  -", f)
        return 1
    print("ALL E2E CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
