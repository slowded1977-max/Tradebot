#!/usr/bin/env python3
"""Start, stop, and report on the self-contained Termux paper fund."""
import argparse
import fcntl
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
import fund_watchdog as wd

DATA = ROOT / "data"


def tmux(*args):
    if not shutil.which("tmux"):
        return subprocess.CompletedProcess(args, 1, "", "tmux not installed")
    return subprocess.run(["tmux", *args], text=True, capture_output=True)


def has_session(name):
    return tmux("has-session", "-t", "=" + name).returncode == 0


def alive(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return stat[0] != "Z"
    except (OSError, IndexError):
        return False


def proc_args(pid):
    try:
        return [x.decode(errors="replace") for x in Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0") if x]
    except OSError:
        return []


def descendants(pid):
    parents = {}
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            try:
                stat = (entry / "stat").read_text().rsplit(")", 1)[1].split()
                parents[int(entry.name)] = int(stat[1])
            except (OSError, ValueError, IndexError):
                pass
    found = {pid}
    changed = True
    while changed:
        changed = False
        for child, parent in parents.items():
            if parent in found and child not in found:
                found.add(child)
                changed = True
    return found


def python_script(pid):
    args = proc_args(pid)
    if len(args) < 2 or not Path(args[0]).name.startswith("python"):
        return None
    rest = args[1:]
    while rest and rest[0] in ("-u", "-B", "-S", "-E", "-s"):
        rest = rest[1:]
    if not rest or rest[0].startswith("-"):
        return None
    p = Path(rest[0])
    if not p.is_absolute():
        try:
            p = Path(os.readlink(f"/proc/{pid}/cwd")) / p
        except OSError:
            return None
    return p


def targets(sessions):
    """Find only this bundle's services and processes in the old named sessions."""
    found = {}
    for service in ("engine", "poller"):
        for pid in wd.processes(service):
            found[pid] = service

    # The previous Termux package could also run its poller under nohup.
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        try:
            if entry.stat().st_uid != os.getuid():
                continue
        except OSError:
            continue
        script = python_script(pid)
        if script is not None and script.name == "hl_poller_termux.py" and alive(pid):
            found[pid] = "legacy"

    for name in sessions:
        if not has_session(name):
            continue
        panes = tmux("list-panes", "-s", "-t", name, "-F", "#{pane_pid}")
        for line in panes.stdout.splitlines():
            if not line.strip().isdigit():
                continue
            for pid in descendants(int(line)):
                script = python_script(pid)
                if script is not None and script.name in (
                    "hl_poller.py", "hl_poller_termux.py", "paper_fund_engine.py"
                ) and alive(pid):
                    if script.name == "paper_fund_engine.py":
                        found.setdefault(pid, "engine")
                    else:
                        found.setdefault(pid, "legacy" if name == "hl_poller" else "poller")
    found.pop(os.getpid(), None)
    return found


def terminate(group):
    active = {pid: proc_args(pid) for pid in group if alive(pid)}
    for pid in active:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if not any(alive(pid) for pid in active):
            return
        time.sleep(0.2)
    for pid, original in active.items():
        if alive(pid) and proc_args(pid) == original:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    time.sleep(0.2)


def stop_all(include_legacy=True):
    sessions = ["hl_poller", "hl_fund"] if include_legacy else ["hl_fund"]
    found = targets(sessions)

    ancestors = set()
    pid = os.getpid()
    while pid > 1 and pid not in ancestors:
        ancestors.add(pid)
        try:
            pid = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            break
    for name in sessions:
        if has_session(name):
            panes = tmux("list-panes", "-s", "-t", name, "-F", "#{pane_pid}")
            for line in panes.stdout.splitlines():
                if line.strip().isdigit() and int(line) in ancestors:
                    raise SystemExit(f"Run this command from a separate Termux shell, outside tmux session {name}.")

    # Stop the consumer first, then the poller so it can persist its trade cache.
    terminate([pid for pid, kind in found.items() if kind == "engine"])
    terminate([pid for pid, kind in found.items() if kind != "engine"])
    for name in sessions:
        if has_session(name):
            result = tmux("kill-session", "-t", "=" + name)
            if result.returncode and has_session(name):
                raise SystemExit(f"Could not stop tmux session {name}: {result.stderr.strip()}")
    remaining = [pid for s in wd.SERVICES for pid in wd.processes(s)]
    if remaining:
        raise SystemExit(f"Some paper fund processes are still running: {remaining}")


def service_command(service):
    cfg = wd.SERVICES[service]
    argv = [sys.executable, "-u", str(ROOT / cfg["script"]), *cfg["args"]]
    log = str(DATA / cfg["log"])
    return (
        f"cd {shlex.quote(str(ROOT))} && exec {shlex.join(argv)} "
        f">> {shlex.quote(log)} 2>&1"
    )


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
    stop_all(include_legacy=True)
    if shutil.which("termux-wake-lock"):
        try:
            subprocess.run(["termux-wake-lock"], check=False, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as e:
            print(f"Warning: could not acquire Termux wake lock: {e}", file=sys.stderr)

    started = time.time()
    result = tmux("new-session", "-d", "-s", "hl_fund", "-n", "poller",
                  "-c", str(ROOT), service_command("poller"))
    if result.returncode:
        raise SystemExit("Could not start poller: " + result.stderr.strip())
    result = tmux("new-window", "-d", "-t", "=hl_fund:", "-n", "engine",
                  "-c", str(ROOT), service_command("engine"))
    if result.returncode:
        stop_all(include_legacy=False)
        raise SystemExit("Could not start paper engine: " + result.stderr.strip())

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
        if time.time() - started > 5 and not has_session("hl_fund"):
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
        if a.action == "start":
            return start(max(0, a.wait))
        stop_all(include_legacy=False)
        if shutil.which("termux-wake-unlock"):
            try:
                subprocess.run(["termux-wake-unlock"], check=False, timeout=10)
            except (OSError, subprocess.TimeoutExpired):
                pass
        print("Stopped tmux session 'hl_fund'. Paper account and trade history are saved in data/.")
        return 0


if __name__ == "__main__":
    sys.exit(main())
