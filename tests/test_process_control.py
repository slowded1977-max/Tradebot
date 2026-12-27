import ast
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DUMMY = r'''
import fcntl, json, os, signal, sys, time
from pathlib import Path
root = Path(__file__).resolve().parent
data = root / "data" if (root / "termux-layout").exists() else root
data.mkdir(exist_ok=True)
name = Path(__file__).stem
lock = open(data / (name + ".lock"), "a+")
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
if not (root / "legacy-empty-lock").exists():
    lock.seek(0); lock.truncate(); lock.write(str(os.getpid()) + "\n"); lock.flush()
(data / (name + ".ready")).write_text(str(os.getpid()))
while True:
    time.sleep(.1)
'''


@unittest.skipUnless(shutil.which("tmux"), "tmux is required for session isolation tests")
class ProcessControlTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="hl-control-test-")
        self.base = Path(self.tmp.name)
        self.root = self.base / "project"
        self.other = self.base / "other"
        self.root.mkdir()
        self.other.mkdir()
        self.termux = (ROOT / "hl_timezone.py").exists()
        self.data = self.root / "data" if self.termux else self.root
        self.data.mkdir(exist_ok=True)
        if self.termux:
            (self.root / "termux-layout").touch()
        self.tmuxdir = self.base / "tmux"
        self.tmuxdir.mkdir()
        self.env = dict(os.environ)
        self.env.pop("TMUX", None)
        self.env.pop("TMUX_PANE", None)
        self.env["TMUX_TMPDIR"] = str(self.tmuxdir)
        self.env["PYTHONDONTWRITEBYTECODE"] = "1"
        bindir = self.base / "bin"
        bindir.mkdir()
        # Avoid changing the host's wake lock during tests.
        for name in ("termux-wake-lock", "termux-wake-unlock"):
            f = bindir / name
            f.write_text("#!/bin/sh\nexit 0\n")
            f.chmod(0o755)
        self.env["PATH"] = str(bindir) + os.pathsep + self.env.get("PATH", "")
        self.children = []

        for name in ("fund_control.py", "fund_watchdog.py", "start_fund.sh", "stop_fund.sh", "status.sh"):
            shutil.copy2(ROOT / name, self.root / name)
        if self.termux:
            for name in ("hl_timezone.py", "America_New_York.tzif"):
                shutil.copy2(ROOT / name, self.root / name)
        else:
            wd = self.root / "fund_watchdog.py"
            s = wd.read_text()
            lines = s.splitlines()
            s = "\n".join(f"BASE = Path({str(self.root)!r})" if line.startswith("BASE = Path(") else line
                           for line in lines) + "\n"
            wd.write_text(s)

        for directory in (self.root, self.other):
            for name in ("hl_poller.py", "paper_fund_engine.py"):
                (directory / name).write_text(DUMMY)

    def tearDown(self):
        # This tmux server is private to the test.
        self.tmux("kill-server")
        for proc in self.children:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
        self.tmp.cleanup()

    def tmux(self, *args):
        return subprocess.run(["tmux", *args], env=self.env, text=True, capture_output=True)

    def control(self, action):
        script = self.root / ("start_fund.sh" if action == "start" else "stop_fund.sh")
        args = ["bash", str(script)]
        if action == "start":
            args += ["--wait", "0"]
        return subprocess.run(args, env=self.env, text=True, capture_output=True, timeout=45)

    def wait_for(self, fn, timeout=5):
        end = time.time() + timeout
        while time.time() < end:
            value = fn()
            if value:
                return value
            time.sleep(.05)
        self.fail("Timed out waiting for test condition")

    def alive(self, pid):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            return stat[0] != "Z"
        except (OSError, IndexError):
            return False

    def spawn(self, directory, name):
        proc = subprocess.Popen([sys.executable, "-u", str(directory / name)], env=self.env,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.children.append(proc)
        data = self.data if directory == self.root else directory
        ready = data / (Path(name).stem + ".ready")
        self.wait_for(lambda: ready.exists() and ready.read_text() == str(proc.pid))
        return proc

    def session(self, name, command="sleep 300"):
        r = self.tmux("new-session", "-d", "-s", name, command)
        self.assertEqual(r.returncode, 0, r.stderr)

    def has(self, name):
        return self.tmux("has-session", "-t", "=" + name).returncode == 0

    def pids(self):
        result = {}
        for name in ("hl_poller", "paper_fund_engine"):
            path = self.data / (name + ".lock")
            if path.exists() and path.read_text().strip():
                result[name] = int(path.read_text().strip())
        return result

    def wait_started(self):
        return self.wait_for(lambda: (
            self.pids() if len(self.pids()) == 2 and all(self.alive(x) for x in self.pids().values()) else None
        ))

    def test_start_cleans_only_own_processes_and_preserves_unrelated_sessions(self):
        own_poller = self.spawn(self.root, "hl_poller.py")
        own_engine = self.spawn(self.root, "paper_fund_engine.py")
        other_poller = self.spawn(self.other, "hl_poller.py")
        other_engine = self.spawn(self.other, "paper_fund_engine.py")
        legacy = self.other / "hl_poller_termux.py"
        legacy.write_text("import time\ntime.sleep(300)\n")
        legacy_proc = subprocess.Popen([sys.executable, str(legacy)], env=self.env)
        self.children.append(legacy_proc)
        self.session("hl_poller", "exec " + shlex.join([sys.executable, str(legacy)]))
        self.session("unrelated")

        result = self.control("start")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        first = self.wait_started()
        own_poller.wait(timeout=3)
        own_engine.wait(timeout=3)
        self.assertNotIn(own_poller.pid, first.values())
        self.assertNotIn(own_engine.pid, first.values())
        for proc in (other_poller, other_engine, legacy_proc):
            self.assertIsNone(proc.poll())
        self.assertTrue(self.has("hl_poller"))
        self.assertTrue(self.has("unrelated"))
        self.assertTrue(self.has("hl_fund"))

        # Restarting replaces this project's own session and processes.
        result = self.control("start")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        second = self.wait_for(lambda: (
            self.pids() if len(self.pids()) == 2 and set(self.pids().values()).isdisjoint(first.values()) else None
        ))
        self.assertTrue(all(not self.alive(pid) for pid in first.values()))

        result = self.control("stop")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.wait_for(lambda: all(not self.alive(pid) for pid in second.values()))
        self.assertFalse(self.has("hl_fund"))
        self.assertTrue(self.has("hl_poller"))
        self.assertTrue(self.has("unrelated"))
        for proc in (other_poller, other_engine, legacy_proc):
            self.assertIsNone(proc.poll())

    def test_foreign_hl_fund_session_is_never_touched(self):
        other = self.spawn(self.other, "hl_poller.py")
        self.session("hl_fund")
        own = self.spawn(self.root, "paper_fund_engine.py")
        for action in ("start", "stop"):
            result = self.control(action)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("not exclusively owned", result.stderr)
            self.assertTrue(self.has("hl_fund"))
            self.assertIsNone(own.poll())
            self.assertIsNone(other.poll())

    def test_reused_pid_and_unrecorded_process_are_not_killed(self):
        other = self.spawn(self.other, "hl_poller.py")
        (self.data / "hl_poller.lock").write_text(str(other.pid) + "\n")
        (self.data / "paper_fund_engine.pid").write_text(str(other.pid) + "\n")
        result = self.control("stop")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIsNone(other.poll())

        own = self.spawn(self.root, "paper_fund_engine.py")
        # Simulate a missing ownership record while the process no longer holds
        # the recorded identity. Remove the lock contents only for this test.
        (self.data / "paper_fund_engine.lock").write_text("")
        # Legacy adoption would recognize a real lock holder, so use a process
        # launched with the same script but without holding the project lock.
        own.terminate()
        own.wait(timeout=3)
        script = self.root / "paper_fund_engine.py"
        script.write_text("import time\ntime.sleep(300)\n")
        unrecorded = subprocess.Popen([sys.executable, str(script)], env=self.env)
        self.children.append(unrecorded)
        self.wait_for(lambda: self.alive(unrecorded.pid))
        result = self.control("stop")
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(unrecorded.poll())
        self.assertIsNone(other.poll())

    def test_legacy_owned_session_and_empty_poller_lock_upgrade(self):
        (self.root / "legacy-empty-lock").touch()
        cmd = "exec " + shlex.join([sys.executable, "-u", str(self.root / "hl_poller.py")])
        self.session("hl_fund", cmd)
        ready = self.data / "hl_poller.ready"
        self.wait_for(ready.exists)
        old = int(ready.read_text())
        self.assertEqual((self.data / "hl_poller.lock").read_text(), "")
        (self.root / "legacy-empty-lock").unlink()
        result = self.control("start")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.wait_for(lambda: not self.alive(old))
        self.wait_started()

    def test_extra_foreign_window_prevents_session_cleanup(self):
        result = self.control("start")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        pids = self.wait_started()
        r = self.tmux("new-window", "-d", "-t", "=hl_fund:", "sleep 300")
        self.assertEqual(r.returncode, 0, r.stderr)
        result = self.control("stop")
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(self.has("hl_fund"))
        self.assertTrue(all(self.alive(pid) for pid in pids.values()))

    def test_watchdog_stop_uses_recorded_pid(self):
        own = self.spawn(self.root, "paper_fund_engine.py")
        other = self.spawn(self.other, "paper_fund_engine.py")
        result = subprocess.run(
            [sys.executable, str(self.root / "fund_watchdog.py"), "--stop", "engine"],
            env=self.env, text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        own.wait(timeout=3)
        self.assertIsNone(other.poll())


class ControlSourceTests(unittest.TestCase):
    def test_no_broad_kill_commands_or_protected_ports(self):
        for name in ("fund_control.py", "fund_watchdog.py", "start_fund.sh", "stop_fund.sh"):
            text = (ROOT / name).read_text()
            for forbidden in ("pkill", "killall", "kill-server", "8090", "8091", "8092"):
                self.assertNotIn(forbidden, text, f"{name} contains {forbidden}")
            if name.endswith(".py"):
                ast.parse(text)


if __name__ == "__main__":
    unittest.main()
