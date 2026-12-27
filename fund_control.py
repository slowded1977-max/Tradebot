#!/usr/bin/env python3
"""Start, stop, and report on this project's own paper fund."""
import argparse
import fcntl
import json
import os
import uuid
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
import fund_watchdog as wd

DATA = wd.BASE
SESSION = "hl_fund"
OWNER_OPTION = "@hl_fund_owner"


def tmux(*args):
    if not shutil.which("tmux"):
        return subprocess.CompletedProcess(args, 1, "", "tmux not installed")
    return subprocess.run(["tmux", *args], text=True, capture_output=True)


def has_session(name=SESSION):
    return tmux("has-session", "-t", "=" + name).returncode == 0


def session_file():
    return DATA / "hl_fund_session.json"


def python_for(service):
    if wd.PYTHON and Path(wd.PYTHON).exists():
        return wd.PYTHON
    return sys.executable


def service_command(service):
    cfg = wd.SERVICES[service]
    argv = [python_for(service), "-u", str(ROOT / cfg["script"]), *cfg["args"]]
    log = str(DATA / cfg["log"])
    return (
        f"cd {shlex.quote(str(ROOT))} && exec {shlex.join(argv)} "
        f">> {shlex.quote(log)} 2>&1"
    )


def session_info():
    if not has_session(SESSION):
        return None
    result = tmux("display-message", "-p", "-t", "=" + SESSION + ":",
                  "#{session_id}|#{session_created}|#{session_name}|#{" + OWNER_OPTION + "}")
    if result.returncode:
        raise SystemExit("Could not inspect tmux session hl_fund; leaving it untouched.")
    parts = result.stdout.strip().split("|", 3)
    if len(parts) != 4 or parts[2] != SESSION:
        raise SystemExit("Could not verify tmux session hl_fund; leaving it untouched.")
    sid, created, _, owner = parts
    panes_result = tmux("list-panes", "-s", "-t", sid, "-F",
                        "#{pane_id}|#{pane_pid}|#{pane_current_path}|#{pane_dead}")
    if panes_result.returncode:
        raise SystemExit("Could not inspect tmux panes; leaving hl_fund untouched.")
    panes = []
    for line in panes_result.stdout.splitlines():
        fields = line.split("|", 3)
        if len(fields) == 4:
            panes.append({"id": fields[0], "pid": int(fields[1]) if fields[1].isdigit() else None,
                          "path": fields[2], "dead": fields[3] == "1"})
    return {"id": sid, "created": created, "owner": owner, "panes": panes}


def pane_service(pane):
    pid = pane["pid"]
    if pid is None:
        return None
    for service in wd.SERVICES:
        if pid in wd.recorded_pids(service) and wd.matches(pid, service):
            return service
    return None


def verify_session(info):
    """Return True only if hl_fund and every pane belong to this project."""
    if info is None:
        return True
    root = str(ROOT)
    if info["owner"]:
        if info["owner"] != root:
            return False
    else:
        # Upgrade path for a session created before ownership markers existed.
        # Every pane must be a verified service recorded by this project.
        if not info["panes"] or not all(pane_service(p) for p in info["panes"]):
            return False

    saved = load(session_file())
    saved_panes = set()
    if isinstance(saved, dict) and saved.get("root") == root and saved.get("id") == info["id"] \
            and saved.get("created") == info["created"]:
        saved_panes = set(saved.get("panes", {}).values())

    for pane in info["panes"]:
        if pane_service(pane):
            continue
        # A pane recorded at creation is ours if its service has exited, but
        # never close a pane that now runs an unrelated live process.
        if pane["id"] in saved_panes:
            if pane["dead"]:
                continue
            pid = pane["pid"]
            if pid is not None and wd.proc_info(pid) is None:
                continue
            # The service may still be starting and not yet have written its PID.
            # Do not assume ownership of an unrecorded live process.
        return False
    return True


def ancestors():
    result = set()
    pid = os.getpid()
    while pid > 1 and pid not in result:
        result.add(pid)
        info = None
        try:
            pid = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            try:
                out = subprocess.run(["ps", "-p", str(pid), "-o", "ppid="], text=True,
                                     capture_output=True, timeout=5).stdout.strip()
                pid = int(out)
            except (OSError, ValueError, subprocess.SubprocessError):
                break
    return result


def preflight():
    for service in wd.SERVICES:
        wd.adopt_legacy(service)
    info = session_info()
    if not verify_session(info):
        raise SystemExit("tmux session 'hl_fund' is not exclusively owned by this project; "
                         "leaving that session and all processes untouched.")
    for service in wd.SERVICES:
        unknown = set(wd.processes(service)) - set(wd.owned(service))
        if unknown:
            raise SystemExit(f"Unrecorded {service} process(es) {sorted(unknown)}; refusing to stop or duplicate them.")
    if info:
        chain = ancestors()
        if any(p["pid"] in chain for p in info["panes"]):
            raise SystemExit("Run this command from a separate shell, outside tmux session hl_fund.")
    return info


def stop_all():
    info = preflight()
    try:
        # Stop the consumer first, then the poller so it can persist its trade cache.
        wd.stop("engine")
        wd.stop("poller")
    except RuntimeError as ex:
        raise SystemExit(str(ex))

    # Services normally close their own panes when they exit. Remove only
    # remaining panes that were verified before shutdown.
    if info:
        deadline = time.monotonic() + 3
        while has_session(SESSION) and time.monotonic() < deadline:
            time.sleep(0.1)
    if info and has_session(SESSION):
        current = session_info()
        if current and current["id"] == info["id"] and current["created"] == info["created"]:
            original = {p["id"] for p in info["panes"]}
            for pane in current["panes"]:
                if pane["id"] not in original:
                    raise SystemExit("tmux session hl_fund changed; leaving remaining panes untouched.")
                pid = pane["pid"]
                if not pane["dead"] and pid is not None and wd.proc_info(pid) is not None:
                    raise SystemExit("tmux pane hl_fund still has a live process; leaving it untouched.")
                tmux("kill-pane", "-t", pane["id"])
    try:
        saved = load(session_file())
        if isinstance(saved, dict) and saved.get("root") == str(ROOT):
            session_file().unlink()
    except FileNotFoundError:
        pass


def save_session(info):
    DATA.mkdir(parents=True, exist_ok=True)
    path = session_file()
    tmp = path.with_name("." + path.name + f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(info, indent=2) + "\n")
    os.replace(tmp, path)



def load(path):
    try:
        with path.open() as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def money(value):
    return "$" + f"{float(value or 0):.2f}"


def status():
    session = "running" if has_session("hl_fund") else "stopped"
    print(f"tmux hl_fund: {session}")
    for service in ("poller", "engine"):
        info = wd.inspect(service)
        label = "Poller" if service == "poller" else "Paper engine"
        if info["alive"]:
            pids = ",".join(str(p) for p in info["pids"])
            freshness = "fresh" if info["fresh"] else "waiting for fresh data / stale"
            detail = f" (data age {info['age_seconds']:.0f}s)" if "age_seconds" in info else ""
            print(f"{label}: RUNNING pid={pids}; {freshness}{detail}")
        else:
            print(f"{label}: STOPPED pid=none")

    latest = load(DATA / "hyperliquid_latest.json")
    if latest:
        markets = latest.get("markets", {})
        ok = sum(1 for m in markets.values() if m.get("status") == "ok")
        connected = any(
            (m.get("taker_flow") or {}).get("websocket_connected") is True
            for m in markets.values()
        )
        print(f"Last poll: #{latest.get('pull')} at {latest.get('timestamp')}; "
              f"markets ok={ok}/{len(markets)}; websocket={'connected' if connected else 'disconnected'}")

    state = load(DATA / "paper_state.json")
    if state is None:
        print("Paper state: not available yet (data/paper_state.json)")
        return
    print(f"Mode: {state.get('mode')} | starting balance={money(state.get('starting_balance'))}")
    print(f"Real orders locked through: {state.get('NO_REAL_ORDERS_UNTIL')}")
    print(f"Updated: {state.get('updated_at')}")
    print(f"Equity: {money(state.get('equity'))} | cash={money(state.get('cash'))}")
    positions = state.get("open_positions") or {}
    print(f"Open positions: {len(positions)}")
    for market, p in positions.items():
        print(f"  {market} {p.get('side')} entry={p.get('entry_price')} "
              f"mark={p.get('mark_price')} stop={p.get('stop_price')} "
              f"leverage={p.get('leverage')}x unrealized={money(p.get('unrealized_pnl'))}")
    print("Watch minutes per market:")
    markets = state.get("markets") or {}
    for market in ("BTC", "ETH", "SOL", "NVDA", "TSLA", "AAPL", "MU", "SP500", "GOLD"):
        m = markets.get(market) or {}
        minutes = float(m.get("watch_minutes") or 0)
        ready = "ready" if m.get("watch_ready") else "not ready"
        print(f"  {market}: {minutes:.1f}/60 ({ready})")
    c = state.get("counters") or {}
    print(f"Ideas: {c.get('total_ideas', state.get('total_ideas', 0))} | "
          f"Kills: {c.get('kills', state.get('kills', 0))} | "
          f"Trades: {c.get('trades', state.get('trades', 0))} | "
          f"Wins: {c.get('wins', 0)} | Losses: {c.get('losses', 0)}")





def start(wait_seconds):
    if sys.version_info < (3, 11):
        raise SystemExit("Python 3.11 or newer is required (Termux Python 3.14 is supported).")
    if not shutil.which("tmux"):
        raise SystemExit("tmux is missing. Install it with: pkg install -y tmux")
    DATA.mkdir(parents=True, exist_ok=True)
    stop_all()
    if shutil.which("termux-wake-lock"):
        try:
            subprocess.run(["termux-wake-lock"], check=False, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as e:
            print(f"Warning: could not acquire Termux wake lock: {e}", file=sys.stderr)

    started = time.time()
    gate = DATA / (".start-gate-" + uuid.uuid4().hex)
    fmt = "#{session_id}|#{session_created}|#{pane_id}|#{pane_pid}"

    def gated(service):
        # Wait until the controller has recorded ownership of this pane.
        cfg = wd.SERVICES[service]
        argv = [python_for(service), "-u", str(ROOT / cfg["script"]), *cfg["args"]]
        code = (
            "import os,sys,time\n"
            "gate,log=sys.argv[1],sys.argv[2]\n"
            "deadline=time.time()+30\n"
            "while not os.path.exists(gate):\n"
            " if time.time()>deadline: sys.exit(1)\n"
            " time.sleep(0.05)\n"
            "open(gate+'.'+str(os.getpid()),'w').close()\n"
            "fd=os.open(log,os.O_WRONLY|os.O_CREAT|os.O_APPEND,0o644)\n"
            "os.dup2(fd,1)\n"
            "os.dup2(fd,2)\n"
            "os.close(fd)\n"
            "os.execv(sys.argv[3],sys.argv[3:])\n"
        )
        return shlex.join([python_for(service), "-c", code, str(gate), str(DATA / cfg["log"]), *argv])

    saved = None
    try:
        result = tmux("new-session", "-d", "-P", "-F", fmt, "-s", SESSION, "-n", "poller",
                      "-c", str(ROOT), gated("poller"))
        if result.returncode:
            raise SystemExit("Could not start poller: " + result.stderr.strip())
        sid, created, pane, pid = result.stdout.strip().split("|")
        saved = {"root": str(ROOT), "id": sid, "created": created, "panes": {"poller": pane}}
        save_session(saved)
        marked = tmux("set-option", "-t", sid, OWNER_OPTION, str(ROOT))
        if marked.returncode:
            raise SystemExit("Could not mark tmux session ownership: " + marked.stderr.strip())
        wd.write_pid("poller", int(pid))

        result = tmux("new-window", "-d", "-P", "-F", fmt, "-t", sid + ":", "-n", "engine",
                      "-c", str(ROOT), gated("engine"))
        if result.returncode:
            # The first pane is still behind the gate; remove only the panes we created.
            tmux("kill-pane", "-t", pane)
            raise SystemExit("Could not start paper engine: " + result.stderr.strip())
        _, _, engine_pane, engine_pid = result.stdout.strip().split("|")
        saved["panes"]["engine"] = engine_pane
        save_session(saved)
        wd.write_pid("engine", int(engine_pid))
        gate.touch()
        deadline = time.time() + 5
        while time.time() < deadline:
            if all(wd.owned(s) for s in wd.SERVICES):
                break
            time.sleep(0.05)
    finally:
        if gate.exists():
            deadline = time.time() + 5
            while time.time() < deadline:
                acks = list(DATA.glob(gate.name + ".*"))
                if len(acks) >= 2:
                    break
                time.sleep(0.05)
            gate.unlink()
            for ack in DATA.glob(gate.name + ".*"):
                ack.unlink()

    print("Started read-only poller and paper engine in tmux session 'hl_fund'.", flush=True)
    print("Waiting for the first live poll and paper cycle...", flush=True)
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        latest = load(DATA / "hyperliquid_latest.json") or {}
        state = load(DATA / "paper_state.json") or {}
        runtime = state.get("runtime") or {}
        engine_pids = wd.processes("engine")
        if (
            latest.get("timestamp_ms", 0) / 1000 >= started
            and state.get("last_feed_ms") == latest.get("timestamp_ms")
            and runtime.get("pid") in engine_pids
            and runtime.get("status") == "running"
        ):
            break
        if time.time() - started > 5 and not has_session(SESSION):
            break
        time.sleep(1)
    status()
    print(f"Logs: {DATA / 'hl_poller.log'} and {DATA / 'paper_fund_engine.log'}")
    print("View: tmux attach -t hl_fund   (Ctrl+b then n switches windows; Ctrl+b then d detaches)")
    if not all(wd.processes(s) for s in wd.SERVICES):
        for name in ("hl_poller.log", "paper_fund_engine.log"):
            path = DATA / name
            if path.exists():
                print(f"--- {name} ---")
                print("\n".join(path.read_text(errors="replace").splitlines()[-15:]))
        return 1
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action", choices=("start", "stop", "status"))
    ap.add_argument("--wait", type=float, default=90, help="Seconds to wait for initial status")
    a = ap.parse_args()
    if a.action == "status":
        status()
        return 0
    DATA.mkdir(parents=True, exist_ok=True)
    with (DATA / "control.lock").open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Another start or stop command is already running.")
        with (DATA / "fund_watchdog.lock").open("a+") as watchdog_lock:
            try:
                fcntl.flock(watchdog_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SystemExit("A watchdog operation is running; try again shortly.")
            if a.action == "start":
                return start(max(0, a.wait))
            stop_all()
        if shutil.which("termux-wake-unlock"):
            try:
                subprocess.run(["termux-wake-unlock"], check=False, timeout=10)
            except (OSError, subprocess.TimeoutExpired):
                pass
        print("Stopped this project's paper fund. Paper account and trade history are saved.")
        return 0


if __name__ == "__main__":
    sys.exit(main())
