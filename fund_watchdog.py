#!/usr/bin/env python3
"""Check or repair the read-only poller and the paper-only fund engine."""
import argparse
import fcntl
import json
import os
import shlex
import tempfile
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


def proc_info(pid):
    """Return command arguments, working directory, and a process identity."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 1:
        return None
    proc = Path(f"/proc/{pid}")
    try:
        raw = (proc / "cmdline").read_bytes()
        stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        if stat[0] == "Z":
            return None
        args = [x.decode(errors="replace") for x in raw.split(b"\0") if x]
        try:
            cwd = os.readlink(proc / "cwd")
        except OSError:
            cwd = None
        if args:
            return {"args": args, "cwd": cwd, "identity": stat[19]}
    except (OSError, IndexError):
        pass
    try:
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "stat=", "-o", "args="],
            text=True, capture_output=True, timeout=5,
        )
        line = result.stdout.strip()
        if result.returncode or not line:
            return None
        parts = line.split(None, 1)
        if len(parts) < 2 or parts[0].startswith("Z"):
            return None
        return {"args": shlex.split(parts[1]), "cwd": None, "identity": None}
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def matches(pid, service):
    info = proc_info(pid)
    if not info:
        return False
    args = info["args"]
    if len(args) < 2 or not Path(args[0]).name.startswith("python"):
        return False
    rest = args[1:]
    while rest and rest[0] in ("-u", "-B", "-S", "-E", "-s"):
        rest = rest[1:]
    if not rest or rest[0].startswith("-"):
        return False
    if "--replay" in rest[1:]:
        return False
    candidate = Path(rest[0])
    if not candidate.is_absolute():
        if not info["cwd"]:
            return False
        candidate = Path(info["cwd"]) / candidate
    try:
        return candidate.resolve() == (ROOT / SERVICES[service]["script"]).resolve()
    except OSError:
        return False


def lock_path(service):
    return BASE / (Path(SERVICES[service]["script"]).stem + ".lock")


def pid_path(service):
    return BASE / (Path(SERVICES[service]["script"]).stem + ".pid")


def recorded_pids(service):
    found = []
    for path in (lock_path(service), pid_path(service)):
        try:
            if path.is_symlink():
                continue
            text = path.read_text().strip()
            if text.isdigit():
                pid = int(text)
                if pid > 1 and pid not in found:
                    found.append(pid)
        except OSError:
            continue
    return found


def discovered(service):
    """Read-only discovery, used to avoid duplicate starts. Never used alone to send signals."""
    found = []
    try:
        entries = list(Path("/proc").iterdir())
    except OSError:
        entries = []
    for entry in entries:
        if entry.name.isdigit():
            pid = int(entry.name)
            try:
                # Cheap filter before inspecting process details.
                raw = (entry / "cmdline").read_bytes()
                if SERVICES[service]["script"].encode() not in raw:
                    continue
            except OSError:
                continue
            if matches(pid, service):
                found.append(pid)
    if not entries:
        try:
            result = subprocess.run(["ps", "-eo", "pid="], text=True, capture_output=True, timeout=5)
            for line in result.stdout.splitlines():
                if line.strip().isdigit() and matches(int(line.strip()), service):
                    found.append(int(line.strip()))
        except (OSError, subprocess.SubprocessError):
            pass
    return sorted(set(found))


def legacy_lock_holders(service):
    """Older pollers held this project's lock without writing their PID into it."""
    lock = lock_path(service)
    try:
        target = lock.stat()
    except OSError:
        return []
    holders = []
    for pid in discovered(service):
        try:
            for fd in Path(f"/proc/{pid}/fd").iterdir():
                try:
                    st = fd.stat()
                    if (st.st_dev, st.st_ino) != (target.st_dev, target.st_ino):
                        continue
                    info = Path(f"/proc/{pid}/fdinfo/{fd.name}").read_text()
                    if "FLOCK" in info and "WRITE" in info:
                        holders.append(pid)
                        break
                except OSError:
                    continue
        except OSError:
            continue
    return holders


def owned(service):
    return sorted(pid for pid in recorded_pids(service) if matches(pid, service))


def processes(service):
    return sorted(set(owned(service)) | set(discovered(service)))


def write_pid(service, pid):
    BASE.mkdir(parents=True, exist_ok=True)
    path = pid_path(service)
    fd, tmp = tempfile.mkstemp(prefix="." + path.name + ".", dir=str(BASE))
    try:
        with os.fdopen(fd, "w") as f:
            f.write(str(pid) + "\n")
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def adopt_legacy(service):
    holders = legacy_lock_holders(service)
    current = owned(service)
    for pid in holders:
        if pid not in current:
            write_pid(service, pid)
            current.append(pid)
    return owned(service)


def send_owned(service, pid, sig, identity=None):
    """Signal only a recorded PID whose executable script still belongs to this project."""
    if pid not in recorded_pids(service) or not matches(pid, service):
        return False
    info = proc_info(pid)
    if info is None or (identity is not None and info["identity"] != identity):
        return False
    fd = None
    try:
        if hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"):
            try:
                fd = os.pidfd_open(pid)
            except ProcessLookupError:
                return False
            except OSError:
                fd = None
        if pid not in recorded_pids(service) or not matches(pid, service):
            return False
        again = proc_info(pid)
        if again is None or again["identity"] != info["identity"]:
            return False
        if fd is not None:
            signal.pidfd_send_signal(fd, sig)
        else:
            os.kill(pid, sig)
        return True
    except ProcessLookupError:
        return False
    finally:
        if fd is not None:
            os.close(fd)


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
    pids = adopt_legacy(service)
    active = {}
    for pid in pids:
        info = proc_info(pid)
        if info and send_owned(service, pid, signal.SIGTERM, info["identity"]):
            active[pid] = info["identity"]

    def running(pid):
        info = proc_info(pid)
        return bool(info and info["identity"] == active[pid] and matches(pid, service))

    deadline = time.time() + 15
    while time.time() < deadline:
        if not any(running(pid) for pid in active):
            break
        time.sleep(0.2)
    for pid, identity in active.items():
        if running(pid):
            send_owned(service, pid, signal.SIGKILL, identity)
    deadline = time.time() + 3
    while time.time() < deadline and any(running(pid) for pid in active):
        time.sleep(0.1)
    remaining = processes(service)
    if remaining:
        raise RuntimeError(f"{service}: process(es) still running and not stopped: {remaining}; "
                           "only verified PIDs recorded in this project's lock/PID files may be stopped")
    path = pid_path(service)
    try:
        text = path.read_text().strip()
        if not text or not text.isdigit() or int(text) in active or not matches(int(text), service):
            path.unlink()
    except FileNotFoundError:
        pass


def start(service):
    existing = processes(service)
    if existing:
        return existing[0]
    cfg = SERVICES[service]
    python = PYTHON if Path(PYTHON).exists() else sys.executable
    BASE.mkdir(parents=True, exist_ok=True)
    with (BASE / cfg["log"]).open("a") as log:
        proc = subprocess.Popen(
            [python, "-u", str(ROOT / cfg["script"]), *cfg["args"]],
            cwd=str(ROOT), stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            start_new_session=True, close_fds=True,
        )
    write_pid(service, proc.pid)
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
    mode.add_argument("--restart", choices=("poller", "engine", "all"), help="Restart this project's recorded services")
    mode.add_argument("--stop", choices=("poller", "engine", "all"), help="Stop this project's recorded services")
    ap.add_argument("--grace", type=float, default=90)
    a = ap.parse_args()
    BASE.mkdir(parents=True, exist_ok=True)
    if a.restart or a.stop:
        selected = a.restart or a.stop
        names = ["engine", "poller"] if selected == "all" else [selected]
        BASE.mkdir(parents=True, exist_ok=True)
        with (BASE / "fund_watchdog.lock").open("a+") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print(json.dumps({"error": "another watchdog operation is running"}))
                return 1
            try:
                for name in names:
                    stop(name)
                result = {}
                if a.restart:
                    for name in reversed(names):
                        result[name] = start(name)
                print(json.dumps({"action": "restart" if a.restart else "stop", "services": names, "pids": result}))
            except RuntimeError as ex:
                print(json.dumps({"error": str(ex)}))
                return 1
        return 0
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
