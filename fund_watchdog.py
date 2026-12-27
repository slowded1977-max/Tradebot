#!/usr/bin/env python3
"""Check or repair the read-only poller and the paper-only fund engine."""
import argparse
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from hl_timezone import new_york

BASE = ROOT / "data"
TZ = new_york()
PYTHON = sys.executable
STALE_SECONDS = 300

SERVICES = {
    "poller": {
        "script": "hl_poller.py",
        "data": "hyperliquid_latest.json",
        "time_ms": "timestamp_ms",
        "time_iso": "timestamp",
        "args": ["--pulls", "0", "--interval", "60"],
        "log": "hl_poller.log",
    },
    "engine": {
        "script": "paper_fund_engine.py",
        "data": "paper_state.json",
        "time_ms": None,
        "time_iso": "updated_at",
        "args": ["--loop", "--interval", "60"],
        "log": "paper_fund_engine.log",
    },
}


def parse_timestamp(data, service):
    cfg = SERVICES[service]
    if cfg["time_ms"] and data.get(cfg["time_ms"]) is not None:
        value = data[cfg["time_ms"]]
        if isinstance(value, bool):
            raise ValueError("invalid epoch timestamp")
        return float(value) / 1000.0
    value = data.get(cfg["time_iso"])
    if not isinstance(value, str):
        raise ValueError("missing timestamp")
    d = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if d.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return d.timestamp()


def processes(service):
    script = SERVICES[service]["script"]
    found = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            args = [x.decode(errors="replace") for x in (entry / "cmdline").read_bytes().split(b"\0") if x]
            if len(args) < 2 or not Path(args[0]).name.startswith("python"):
                continue
            stat = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            if stat[0] == "Z":
                continue
            # Ignore Python -c commands; only match the executed script argument.
            rest = args[1:]
            while rest and rest[0] in ("-u", "-B", "-S", "-E", "-s"):
                rest = rest[1:]
            if not rest:
                continue
            candidate = Path(rest[0])
            if not candidate.is_absolute():
                candidate = Path(os.readlink(entry / "cwd")) / candidate
            if candidate.resolve() == (ROOT / script).resolve():
                found.append(int(entry.name))
        except (OSError, ValueError, IndexError):
            continue
    return sorted(found)


def inspect(service):
    cfg = SERVICES[service]
    pids = processes(service)
    result = {"service": service, "pids": pids, "alive": bool(pids)}
    try:
        data = json.loads((BASE / cfg["data"]).read_text())
        ts = parse_timestamp(data, service)
        age = time.time() - ts
        result.update({
            "data_time": datetime.fromtimestamp(ts, TZ).isoformat(timespec="seconds"),
            "age_seconds": round(age, 1),
            "fresh": -60 <= age <= STALE_SECONDS,
        })
    except (OSError, ValueError, TypeError, OverflowError) as e:
        result.update({"fresh": False, "error": str(e)})
    result["healthy"] = bool(result["alive"] and result["fresh"])
    return result


def stop(service):
    for pid in processes(service):
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.time() + 15
    while time.time() < deadline:
        if not processes(service):
            return
        time.sleep(0.5)
    for pid in processes(service):
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    time.sleep(0.5)


def start(service):
    existing = processes(service)
    if existing:
        return existing[0]
    cfg = SERVICES[service]
    python = PYTHON if Path(PYTHON).exists() else sys.executable
    with (BASE / cfg["log"]).open("a") as log:
        proc = subprocess.Popen(
            [python, "-u", str(ROOT / cfg["script"]), *cfg["args"]],
            cwd=str(ROOT), stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            start_new_session=True, close_fds=True,
        )
    return proc.pid


def wait_fresh(service, seconds, since=None):
    deadline = time.time() + seconds
    while time.time() < deadline:
        status = inspect(service)
        if status["healthy"]:
            if since is None:
                return status
            try:
                data = json.loads((BASE / SERVICES[service]["data"]).read_text())
                if parse_timestamp(data, service) >= since:
                    return status
            except (OSError, ValueError, TypeError):
                pass
        time.sleep(2)
    status = inspect(service)
    if since is not None:
        try:
            data = json.loads((BASE / SERVICES[service]["data"]).read_text())
            if parse_timestamp(data, service) < since:
                status["healthy"] = False
                status["error"] = "no new data written since restart"
        except (OSError, ValueError, TypeError):
            status["healthy"] = False
    return status


def run(repair=False, grace=90):
    initial = {name: inspect(name) for name in SERVICES}
    actions = []
    # After the host wakes, alive processes need a chance to write a new cycle.
    if grace > 0 and any(v["alive"] and not v["fresh"] for v in initial.values()):
        deadline = time.time() + grace
        while time.time() < deadline:
            current = {name: inspect(name) for name in SERVICES}
            if not any(v["alive"] and not v["fresh"] for v in current.values()):
                break
            time.sleep(2)

    checked = {name: inspect(name) for name in SERVICES}
    if repair:
        for name in ("poller", "engine"):
            status = inspect(name)
            if status["healthy"]:
                continue
            if status["alive"]:
                stop(name)
                action = "restarted"
            else:
                action = "started"
            started_at = time.time()
            pid = start(name)
            after = wait_fresh(name, 45, since=started_at)
            actions.append({"service": name, "action": action, "pid": pid, "healthy": after["healthy"]})

    final = {name: inspect(name) for name in SERVICES}
    return {
        "checked_at": datetime.now(TZ).isoformat(timespec="seconds"),
        "mode": "repair" if repair else "check",
        "initial": initial,
        "after_grace": checked,
        "actions": actions,
        "final": final,
        "healthy": all(v["healthy"] for v in final.values()),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="Read-only health check (default)")
    mode.add_argument("--repair", action="store_true", help="Restart only unhealthy services after a grace period")
    ap.add_argument("--grace", type=float, default=90)
    a = ap.parse_args()
    BASE.mkdir(parents=True, exist_ok=True)
    if a.repair:
        with (BASE / "fund_watchdog.lock").open("a+") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print(json.dumps({"error": "another watchdog repair is running"}))
                return 1
            result = run(True, max(0, a.grace))
    else:
        result = run(False, 0)
    print(json.dumps(result, indent=2))
    return 0 if result["healthy"] else 1


if __name__ == "__main__":
    sys.exit(main())
