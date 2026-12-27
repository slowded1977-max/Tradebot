#!/usr/bin/env python3
"""Hyperliquid hedge fund: strictly paper-only, local-file trading engine.

Reads the public market feed and writes simulated state. No network access,
wallet access, private keys, or real-order capability exists in this program.
"""
import argparse
import copy
import fcntl
import hashlib
import hmac
import json
import math
import os
import secrets
import signal
import statistics
import sys
import tempfile
import time
import traceback
import uuid
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hl_timezone import new_york

BASE = Path(__file__).resolve().parent / "data"
FEED = BASE / "hyperliquid_feed.jsonl"
STATE = BASE / "paper_state.json"
LEDGER = BASE / "scribe_ledger.jsonl"
LOCK = BASE / "paper_fund_engine.lock"
TZ = new_york()

PAPER_ONLY = True
NO_REAL_ORDERS_UNTIL = "2027-01-02T23:59:59-05:00"
MINUTE = 60_000
HOUR = 60 * MINUTE
MAX_GAP_MS = 90_000
STALE_MS = 180_000
COOLDOWN_MS = 30 * MINUTE
MAX_LEVERAGE = 10.0
STOP_PCT = 0.003
TAKER_FEE = 0.00035
PRICE_TOLERANCE = 0.0005
TP_PLAN = ((0.40, 0.0035), (0.35, 0.0065), (0.25, 0.0100))
WEIGHTED_WIN = sum(f * t for f, t in TP_PLAN)

MARKETS = {
    "BTC": ("HUNTER", "BTC"),
    "ETH": ("HUNTER", "ETH"),
    "SOL": ("HUNTER", "SOL"),
    "NVDA": ("ORACLE", "xyz:NVDA"),
    "TSLA": ("ORACLE", "xyz:TSLA"),
    "AAPL": ("ORACLE", "xyz:AAPL"),
    "MU": ("ORACLE", "xyz:MU"),
    "SP500": ("ORACLE", "xyz:SP500"),
    "GOLD": ("MINER", "xyz:GOLD"),
}
SCOUTS = ("HUNTER", "ORACLE", "MINER")


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, TZ).isoformat(timespec="milliseconds")


def wall_ms():
    return int(time.time() * 1000)


def parse_ms(value):
    if not isinstance(value, str):
        return None
    try:
        d = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if d.tzinfo is None:
            return None
        return int(d.timestamp() * 1000)
    except ValueError:
        return None


def num(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        x = float(v)
    except (TypeError, ValueError, OverflowError):
        return None
    return x if math.isfinite(x) else None


def positive(v):
    x = num(v)
    return x if x is not None and x > 0 else None


def clip(x, lo=0.0, hi=1.0):
    return max(lo, min(hi, x))


def same(a, b, rel=1e-9):
    a, b = num(a), num(b)
    return a is not None and b is not None and math.isclose(a, b, rel_tol=rel, abs_tol=1e-10)


def assert_paper(mode="PAPER"):
    if mode != "PAPER" or not PAPER_ONLY:
        raise PermissionError(
            "Real orders are disabled; this engine is permanently paper-only "
            f"(hard lock through {NO_REAL_ORDERS_UNTIL})."
        )


def classify(s):
    s = num(s)
    if s is None:
        return "WAIT"
    if s > 0.70:
        return "FORWARD"
    if s < 0.40:
        return "DROP"
    return "WAIT"


def expectancy(p, win=WEIGHTED_WIN, loss=STOP_PCT):
    return p * win - (1.0 - p) * loss


def atomic_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix="." + path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f, indent=2, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def verified_flow(d, ts=None):
    """Select actual taker flow with sufficient measured coverage for v2 feed records."""
    if not isinstance(d, dict):
        return None
    flow = d.get("taker_flow")
    if not isinstance(flow, dict) or flow.get("quality_version") != 2:
        return None
    end = parse_ms(flow.get("window_end"))
    if end is None or (ts is not None and end != ts):
        return None

    def valid(w, minutes, minimum, min_trades):
        if not isinstance(w, dict) or w.get("minutes") != minutes:
            return None
        we, ws = num(w.get("end_ms")), num(w.get("start_ms"))
        if we is None or ws is None or we != (end // MINUTE) * MINUTE or we - ws != minutes * MINUTE:
            return None
        b, sell = num(w.get("buy_volume")), num(w.get("sell_volume"))
        cv, cov = num(w.get("coverage")), num(w.get("coverage"))
        count = num(w.get("trade_count"))
        cv = num(w.get("candle_volume"))
        if None in (b, sell, cv, cov, count):
            return None
        if b < 0 or sell < 0 or b + sell <= 0 or cv <= 0 or count < min_trades:
            return None
        if w.get("candle_count") != minutes:
            return None
        actual = (b + sell) / cv
        if not same(actual, cov, rel=1e-6) or not minimum <= actual <= 1.20:
            return None
        return {"share": b / (b + sell), "coverage": actual, "minutes": minutes}

    hourly = valid(flow.get("aligned_hour"), 60, 0.50, 1)
    if hourly:
        hourly["source"] = "hourly"
        return hourly
    windows = flow.get("recent_windows")
    if isinstance(windows, list):
        for minutes in (30, 15):
            for w in windows:
                recent = valid(w, minutes, 0.70, 10)
                if recent:
                    recent["source"] = f"recent_{minutes}m"
                    return recent
    return None


def buyer_flow(d):
    """Actual taker flow only; candle-direction estimates are never substituted."""
    if not isinstance(d, dict):
        return None, None
    flow = d.get("taker_flow")
    if isinstance(flow, dict) and flow.get("quality_version") == 2:
        selected = verified_flow(d)
        if selected:
            return selected["share"], selected["source"]
    for bk, sk, label in (
        ("buy_volume_1h", "sell_volume_1h", "hourly"),
        ("buy_volume_recent", "sell_volume_recent", "recent"),
    ):
        b, s = num(d.get(bk)), num(d.get(sk))
        if b is not None and s is not None and b >= 0 and s >= 0 and b + s > 0:
            return b / (b + s), label
    return None, None


class PipelineError(ValueError):
    pass


class FeedTailer:
    """Incrementally read complete JSONL records without modifying the feed."""

    def __init__(self, path):
        self.path = Path(path)
        self.offset = 0
        self.inode = None
        self.history = {m: [] for m in MARKETS}
        self.watch_start = {m: None for m in MARKETS}
        self.watch_count = {m: 0 for m in MARKETS}
        self.first_live = {m: None for m in MARKETS}
        self.last_oi = {m: None for m in MARKETS}
        self.backfill_info = {m: None for m in MARKETS}
        self.latest = None
        self.errors = 0
        self.last_error = None

    def reset(self):
        self.offset = 0
        self.history = {m: [] for m in MARKETS}
        self.watch_start = {m: None for m in MARKETS}
        self.watch_count = {m: 0 for m in MARKETS}
        self.first_live = {m: None for m in MARKETS}
        self.last_oi = {m: None for m in MARKETS}
        self.backfill_info = {m: None for m in MARKETS}
        self.latest = None

    def read(self):
        if not self.path.exists():
            return []
        out = []
        with self.path.open("rb") as f:
            st = os.fstat(f.fileno())
            ident = (st.st_dev, st.st_ino)
            if self.inode is not None and (ident != self.inode or st.st_size < self.offset):
                self.reset()
            self.inode = ident
            f.seek(self.offset)
            while True:
                line = f.readline()
                if not line:
                    break
                if not line.endswith(b"\n"):
                    break
                self.offset = f.tell()
                if not line.strip():
                    continue
                try:
                    rec = self.compact(json.loads(line))
                except (ValueError, TypeError, AttributeError) as e:
                    self.errors += 1
                    self.last_error = str(e)
                    continue
                if self.latest is not None and rec["timestamp_ms"] <= self.latest["timestamp_ms"]:
                    continue
                out.append(rec)
                self.latest = rec
        return out

    @staticmethod
    def compact(raw):
        if not isinstance(raw, dict):
            raise ValueError("feed record is not an object")
        ts = raw.get("timestamp_ms")
        if ts is None:
            ts = parse_ms(raw.get("timestamp"))
        if isinstance(ts, bool) or not isinstance(ts, (int, float)) or not math.isfinite(ts):
            raise ValueError("feed record has no valid timestamp")
        markets = raw.get("markets")
        if not isinstance(markets, dict):
            raise ValueError("feed record has no markets")
        keys = (
            "agent", "symbol", "status", "errors", "mid_price", "volume_1h",
            "buy_volume_1h", "sell_volume_1h", "buy_volume_recent", "sell_volume_recent",
            "buyer_share", "funding", "open_interest", "max_leverage", "taker_flow", "candle_backfill",
        )
        compact = {}
        for m in MARKETS:
            d = markets.get(m)
            if isinstance(d, dict):
                compact[m] = {k: d[k] for k in keys if k in d}
        events = []
        for e in raw.get("stream_events") or []:
            if isinstance(e, dict) and e.get("event") != "connected":
                events.append({"time_ms": parse_ms(e.get("time")), "event": e.get("event")})
        return {
            "timestamp_ms": int(ts),
            "pull": raw.get("pull"),
            "completed_ms": parse_ms(raw.get("completed_at")),
            "read_only": raw.get("read_only"),
            "markets": compact,
            "stream_issues": events,
        }

    def recover_history(self, m, d, ts, rec):
        """Rebuild a 60-minute history from complete, real Hyperliquid candles."""
        first = self.first_live.get(m)
        bf = d.get("candle_backfill")
        if not first or first[1] != d.get("symbol") or rec.get("read_only") is not True:
            return None
        if not isinstance(bf, dict) or bf.get("source") != "Hyperliquid candleSnapshot 1m":
            return None
        if bf.get("symbol") != d.get("symbol") or not isinstance(bf.get("points"), list):
            return None
        points = []
        try:
            for row in bf["points"]:
                if not isinstance(row, list) or len(row) < 3:
                    return None
                t = num(row[0])
                price, vol = positive(row[1]), num(row[2])
                if t is None or price is None or vol is None or vol < 0:
                    return None
                t = int(t)
                if t > ts:
                    return None
                if points and t - points[-1]["ts"] != MINUTE:
                    return None
                if t == ts:
                    continue
                points.append({"ts": t, "data": {
                    "symbol": d.get("symbol"), "mid_price": price, "volume_1h": vol,
                    "backfilled": True,
                }})
        except (TypeError, ValueError, OverflowError):
            return None
        if len(points) < 60 or points[0]["ts"] > ts - HOUR or ts - points[-1]["ts"] > 2 * MINUTE:
            return None
        return points

    def observe(self, rec):
        ts = rec["timestamp_ms"]
        for m in MARKETS:
            d = rec["markets"].get(m)
            h = self.history[m]
            price = positive(d.get("mid_price")) if d else None
            if price is None:
                self.watch_start[m] = None
                self.watch_count[m] = 0
                h.clear()
                continue
            symbol = d.get("symbol")
            first = self.first_live[m]
            if first is not None and first[1] != symbol:
                self.first_live[m] = None
                self.last_oi[m] = None
                self.backfill_info[m] = None
                first = None

            gap = (
                self.watch_start[m] is None
                or not h
                or ts - h[-1]["ts"] > MAX_GAP_MS
                or ts <= h[-1]["ts"]
                or symbol != h[-1]["data"].get("symbol")
            )
            # If an earlier recovery attempt had no candles, a later periodic
            # backfill can still restore the required hour.
            incomplete = self.watch_start[m] is not None and ts - self.watch_start[m] < HOUR
            recovered = None
            if first is not None and (gap or (incomplete and d.get("candle_backfill"))):
                recovered = self.recover_history(m, d, ts, rec)

            if recovered is not None:
                h[:] = recovered
                # Backfill restores market history, but a newly discovered market
                # still must have been observed live for 60 minutes.
                self.watch_start[m] = max(recovered[0]["ts"], first[0])
                self.watch_count[m] = len(recovered)
                self.backfill_info[m] = {
                    "at": iso(ts), "source": "Hyperliquid candleSnapshot 1m",
                    "candles": len(recovered),
                }
            elif gap:
                self.watch_start[m] = ts
                self.watch_count[m] = 0
                h.clear()
                self.backfill_info[m] = None

            if self.first_live[m] is None:
                self.first_live[m] = (ts, symbol)

            oi = positive(d.get("open_interest"))
            previous_oi = self.last_oi[m]
            entry = {"ts": ts, "data": d}
            if previous_oi and previous_oi[2] == symbol:
                entry["previous_oi"] = previous_oi[0]
                entry["previous_oi_ts"] = previous_oi[1]
            h.append(entry)
            if oi is not None:
                self.last_oi[m] = (oi, ts, symbol)
            self.watch_count[m] += 1
            cutoff = ts - HOUR
            while len(h) > 1 and h[1]["ts"] <= cutoff:
                h.pop(0)

    def watch_minutes(self, m, ts=None):
        start = self.watch_start.get(m)
        h = self.history.get(m) or []
        if start is None or not h:
            return 0.0
        if ts is not None and h[-1]["ts"] != ts:
            return 0.0
        return max(0.0, (h[-1]["ts"] - start) / MINUTE)

    def watched(self, m, ts):
        h = self.history.get(m) or []
        return (
            bool(h)
            and h[-1]["ts"] == ts
            and self.watch_minutes(m, ts) >= 60.0
            and self.watch_count.get(m, 0) >= 41
        )


def metrics(feed, m, ts):
    h = [o for o in feed.history[m] if ts - HOUR - MAX_GAP_MS <= o["ts"] <= ts]
    if not h or h[-1]["ts"] != ts:
        return None
    starts = [i for i, o in enumerate(h) if o["ts"] <= ts - HOUR]
    if starts:
        h = h[starts[-1]:]
    d = h[-1]["data"]
    prices = [float(o["data"]["mid_price"]) for o in h]
    vol = num(d.get("volume_1h"))
    baseline = [num(o["data"].get("volume_1h")) for o in h[:-1]]
    baseline = [v for v in baseline if v is not None and v >= 0]
    share, source = buyer_flow(d)
    result = {
        "price": prices[-1],
        "volume_1h": vol,
        "buyer_share": share,
        "buyer_source": source,
        "return_60m": prices[-1] / prices[0] - 1.0,
        "S": None,
        "components": None,
    }
    if vol is None or vol < 0 or not baseline or share is None:
        return result
    mean = statistics.fmean(baseline)
    sd = statistics.pstdev(baseline)
    z = (vol - mean) / sd if sd > 1e-12 else 0.0
    z = clip(z, -20.0, 20.0)
    vol_norm = 1.0 / (1.0 + math.exp(-z))
    # +0.30% over 60 minutes maps to 1; -0.30% maps to 0.
    trend = clip(0.5 + result["return_60m"] / (2.0 * 0.003))
    comps = {"vol_z": z, "vol_z_norm": vol_norm, "buyer_share": share, "trend_norm": trend}
    result["components"] = comps
    result["S"] = clip((vol_norm + share + trend) / 3.0)

    recent = next((o for o in reversed(h) if o["ts"] <= ts - 15 * MINUTE), h[0])
    result["return_15m"] = prices[-1] / float(recent["data"]["mid_price"]) - 1.0
    result["mean_price"] = statistics.fmean(prices)
    path = sum(abs(b - a) for a, b in zip(prices, prices[1:]))
    result["efficiency"] = abs(prices[-1] - prices[0]) / path if path > 0 else 0.0
    oi0, oi1 = positive(h[0]["data"].get("open_interest")), positive(d.get("open_interest"))
    if oi0 is None and h[0]["data"].get("backfilled"):
        # Use the earliest actual open-interest observation in the recovered window.
        for o in h[:-1]:
            oi0 = positive(o["data"].get("open_interest"))
            if oi0 is not None:
                break
        if oi0 is None:
            prev_ts = h[-1].get("previous_oi_ts")
            if prev_ts is not None and 0 < ts - prev_ts <= 2 * HOUR:
                oi0 = positive(h[-1].get("previous_oi"))
    result["oi_change"] = oi1 / oi0 - 1.0 if oi0 and oi1 else None
    return result


class Scribe:
    name = "SCRIBE"

    def __init__(self, engine):
        self.e = engine

    def log(self, market, stage, event, reason, result, **details):
        e = self.e
        entry = {
            "event_id": uuid.uuid4().hex,
            "time": iso(e.clock),
            "recorded_at": iso(wall_ms()),
            "feed_time": iso(e.current["timestamp_ms"]) if e.current else None,
            "market": market,
            "stage": stage,
            "event": event,
            "reason": " ".join(str(reason).splitlines()),
            "result": result,
            "mode": "PAPER",
        }
        if details:
            entry["details"] = details
        e.state["pending_events"].append(entry)
        e.state["counters"]["ledger_events"] += 1
        return entry


class Scout:
    def __init__(self, engine, name):
        self.e = engine
        self.name = name

    def _forbidden(self, *args, **kwargs):
        self.e.scribe.log(None, self.name, "RULE_VIOLATION", "Rule #5: scout cannot approve, size, or execute", "REJECTED")
        raise PipelineError("Rule #5: scout cannot approve, size, or execute")

    approve = size = execute = _forbidden

    def scan(self, m):
        e = self.e
        if m not in MARKETS or MARKETS[m][0] != self.name:
            raise PipelineError(f"{self.name} cannot scan market {m}")
        ts = e.current["timestamp_ms"]
        d = e.current["markets"].get(m) or {}
        met = metrics(e.feed, m, ts)
        watched = e.feed.watched(m, ts)
        info = {
            "agent": self.name,
            "symbol": d.get("symbol"),
            "mid_price": positive(d.get("mid_price")),
            "watch_minutes": round(e.feed.watch_minutes(m, ts), 2),
            "watch_ready": watched,
            "watch_started": iso(e.feed.watch_start[m]) if e.feed.watch_start[m] else None,
            "backfill": e.feed.backfill_info.get(m),
            "buyer_source": met.get("buyer_source") if met else None,
            "S": met["S"] if met else None,
            "components": met["components"] if met else None,
            "status": "WAIT",
            "reason": "",
        }
        previous = e.state["markets"].get(m, {})
        e.state["markets"][m] = info

        def wait(reason, status="WAIT"):
            info.update(status=status, reason=reason)
            if previous.get("status") != status:
                e.scribe.log(m, self.name, status, reason, "WAIT")
            return None

        if not watched:
            return wait(f"Rule #4: watched {info['watch_minutes']:.2f}/60 continuous minutes", "WATCHING")
        if not e.fresh(ts):
            return wait("Feed snapshot is stale or in the future; no new idea", "STALE")
        if not met or met["S"] is None:
            return wait("Missing volume or actual taker flow; waiting", "MISSING_DATA")
        if e.current.get("read_only") is not True:
            return wait("Feed is not marked read-only; waiting", "MISSING_DATA")

        s = met["S"]
        decision = classify(s)
        if decision == "DROP":
            info.update(status="DROP", reason=f"S={s:.4f} < 0.40")
            e.state["counters"]["drops"] += 1
            e.scribe.log(m, self.name, "DROP", info["reason"], "DROP", S=s, components=met["components"])
            return None
        if decision == "WAIT":
            info.update(status="WAIT", reason=f"S={s:.4f} is between 0.40 and 0.70")
            return None

        info.update(status="FORWARD", reason=f"S={s:.4f} > 0.70")
        idea = {
            "id": uuid.uuid4().hex,
            "market": m,
            "symbol": d.get("symbol"),
            "scout": self.name,
            "side": "LONG",
            "timestamp_ms": ts,
            "S": s,
            "metrics": copy.deepcopy(met),
            "pipeline": [self.name],
            "decisions": {},
        }
        e.seal(idea)
        e.state["counters"]["total_ideas"] += 1
        e.scribe.log(m, self.name, "IDEA", info["reason"], "FORWARD", idea_id=idea["id"], S=s, components=met["components"])
        return idea


class Stage:
    name = ""

    def __init__(self, engine):
        self.e = engine

    def check(self, idea, expected_count, actor=None):
        e = self.e
        actor = self.name if actor is None else actor
        if actor != self.name:
            raise PipelineError(f"Rule #5: {actor} cannot act as {self.name}")
        if not isinstance(idea, dict):
            raise PipelineError("Missing pipeline idea")
        m = idea.get("market")
        if m not in MARKETS:
            raise PipelineError("Unknown market")
        scout = MARKETS[m][0]
        expected = [scout, "GUARD", "JUDGE", "BANKER"][:expected_count]
        if idea.get("scout") != scout or idea.get("pipeline") != expected:
            raise PipelineError(f"Rule #5: expected pipeline {expected}, got {idea.get('pipeline')}")
        if not e.verify(idea):
            raise PipelineError("Pipeline record signature is invalid")
        if e.current is None or idea.get("timestamp_ms") != e.current["timestamp_ms"]:
            raise PipelineError("Idea does not belong to the current feed snapshot")
        if idea.get("id") in e.terminated:
            raise PipelineError("Idea was already terminated")
        return True

    def advance(self, idea, decision):
        idea["pipeline"].append(self.name)
        idea["decisions"][self.name] = decision
        self.e.seal(idea)
        return idea

    def kill(self, idea, reason, **details):
        e = self.e
        e.terminated.add(idea["id"])
        e.state["counters"]["kills"] += 1
        e.scribe.log(idea["market"], self.name, "KILL", reason, "KILL", idea_id=idea["id"], **details)
        e.state["markets"][idea["market"]].update(status="KILL", reason=f"{self.name}: {reason}")
        return None


class Guard(Stage):
    name = "GUARD"

    def estimate(self, s, market):
        # Conservative prior: 35% at the signal threshold, rising to at most 55%.
        strength = clip((s - 0.70) / 0.30)
        prior = 0.35 + 0.20 * strength
        closed = [t for t in self.e.state["closed_trades"] if t["market"] == market][-50:]
        n = len(closed)
        wins = sum(1 for t in closed if t["net_pnl"] > 0)
        # 20 pseudo-observations limit the influence of a small historical sample.
        p = (prior * 20.0 + wins) / (20.0 + n)
        return p, {"prior": prior, "historical_trades": n, "historical_wins": wins, "prior_weight": 20}

    def review(self, idea, actor=None):
        self.check(idea, 1, actor)
        e = self.e
        m = idea["market"]
        s = num(idea.get("S"))
        if s is None or s <= 0.70 or s > 1:
            return self.kill(idea, "Signal does not exceed 0.70")
        p, basis = self.estimate(s, m)
        ev = expectancy(p)
        calc = {
            "E": ev, "p": p, "win": WEIGHTED_WIN, "loss": STOP_PCT,
            "probability_basis": basis,
            "estimated_round_trip_fees": 2 * TAKER_FEE,
            "E_after_estimated_fees": ev - 2 * TAKER_FEE,
        }
        violation = e.entry_violation(m, idea)
        if violation:
            return self.kill(idea, violation, **calc)
        if not math.isfinite(ev) or ev <= 0:
            return self.kill(idea, f"E={ev:.8f} <= 0; p={p:.6f}; win={WEIGHTED_WIN:.6f}; loss={STOP_PCT:.6f}", **calc)
        e.scribe.log(m, self.name, "PASS", f"E={ev:.8f} > 0; p={p:.6f}; win={WEIGHTED_WIN:.6f}; loss={STOP_PCT:.6f}", "PASS", idea_id=idea["id"], **calc)
        return self.advance(idea, {"result": "PASS", **calc})


class Judge(Stage):
    name = "JUDGE"

    def debate(self, idea):
        e = self.e
        m = idea["market"]
        d = e.current["markets"].get(m) or {}
        met = idea.get("metrics") or {}
        missing = []
        for k in ("mid_price", "volume_1h", "funding", "open_interest"):
            v = num(d.get(k))
            if v is None or (k in ("mid_price", "open_interest") and v <= 0):
                missing.append(k)
        if d.get("status") != "ok" or d.get("errors"):
            missing.append("market status is partial or unavailable")
        flow = d.get("taker_flow")
        coverage = None
        ts = e.current["timestamp_ms"]
        selected = None
        if not isinstance(flow, dict):
            missing.append("taker_flow")
        elif flow.get("quality_version") == 2:
            selected = verified_flow(d, ts)
            if selected is None:
                missing.append("taker flow is partial: insufficient actual trade coverage")
            else:
                coverage = selected["coverage"]
        else:
            coverage = num(flow.get("observed_to_candle_volume_ratio"))
            if coverage is None or coverage < 0:
                missing.append("taker coverage")
            if flow.get("full_hour") is not True:
                # The poller leaves full_hour=false permanently after any websocket
                # disconnect. Accept that sticky flag only when the rolling hour is
                # fully collected, currently connected, free of recent disruptions,
                # and has at least 50% observed taker coverage.
                started = parse_ms(flow.get("collection_started"))
                recent_issues = [
                    x for x in e.current.get("stream_issues", [])
                    if x.get("time_ms") is None or x["time_ms"] >= ts - HOUR
                ]
                recovered = (
                    flow.get("full_hour") is False
                    and started is not None and ts - started >= HOUR
                    and flow.get("websocket_connected") is True
                    and bool(e.current.get("stream_issues"))
                    and not recent_issues
                    and coverage is not None and coverage >= 0.50
                )
                if not recovered:
                    missing.append("taker flow is partial")
        if isinstance(flow, dict) and flow.get("quality_version") == 2:
            if selected is not None:
                if met.get("buyer_source") != selected["source"]:
                    missing.append("taker flow window mismatch")
                comps_now = met.get("components") or {}
                if not same(comps_now.get("buyer_share"), selected["share"]):
                    missing.append("taker flow value mismatch")
        elif met.get("buyer_source") != "hourly":
            missing.append("hourly taker flow")
        for k in ("return_60m", "return_15m", "mean_price", "efficiency", "oi_change"):
            if num(met.get(k)) is None:
                missing.append(k)
        if not e.fresh(ts):
            missing.append("fresh snapshot")
        if missing:
            return "KILL", "Unsure: missing, partial, or stale data: " + ", ".join(missing), {"bull": [], "bear": []}

        comps = met.get("components") or {}
        if any(num(comps.get(k)) is None for k in ("vol_z", "buyer_share", "trend_norm")):
            return "KILL", "Unsure: missing signal components", {"bull": [], "bear": []}

        bull, bear = [], []
        if comps["vol_z"] > 0:
            bull.append(f"volume expansion z={comps['vol_z']:.2f}")
        if comps["buyer_share"] >= 0.55:
            bull.append(f"buyer dominance={comps['buyer_share']:.3f}")
        if met["return_60m"] > 0 and met["return_15m"] > 0 and met["price"] >= met["mean_price"]:
            bull.append("60m and 15m trends aligned upward")
        if met["oi_change"] >= -0.05:
            bull.append(f"healthy open interest change={met['oi_change']:.4%}")

        funding = float(d["funding"])
        if funding > 0.00003:
            bear.append(f"crowded hourly funding={funding:.6%}")
        if coverage < 0.50:
            bear.append(f"weak taker coverage={coverage:.1%}")
        if met["return_60m"] > 0.015 or met["return_15m"] > 0.008:
            bear.append("stretched price move")
        if met["efficiency"] < 0.20:
            bear.append(f"choppy range efficiency={met['efficiency']:.2f}")
        if met["oi_change"] < -0.05:
            bear.append("declining open interest")
        if comps["buyer_share"] < 0.50:
            bear.append("sellers dominate taker flow")
        if met["return_60m"] <= 0 or met["return_15m"] <= 0:
            bear.append("trend is not aligned upward")

        details = {"bull": bull, "bear": bear, "bull_score": len(bull), "bear_score": len(bear)}
        if selected is not None:
            details["taker_flow"] = {
                "source": selected["source"], "minutes": selected["minutes"],
                "coverage": selected["coverage"],
            }
        summary = f"bull {len(bull)} vs bear {len(bear)}"
        if len(bull) == len(bear):
            return "KILL", f"Unsure: debate tied ({summary})", details
        if len(bull) < 3 or len(bull) <= len(bear):
            return "KILL", f"Unsure or bearish: {summary}; bull=[{'; '.join(bull)}]; bear=[{'; '.join(bear)}]", details
        return "PASS", f"{summary}; bull=[{'; '.join(bull)}]; bear=[{'; '.join(bear)}]", details

    def review(self, idea, actor=None):
        self.check(idea, 2, actor)
        if idea["decisions"].get("GUARD", {}).get("result") != "PASS":
            raise PipelineError("JUDGE requires GUARD PASS")
        try:
            result, reason, details = self.debate(idea)
        except (KeyError, TypeError, ValueError, ZeroDivisionError) as ex:
            result, reason, details = "KILL", f"Unsure: invalid market data ({type(ex).__name__})", {}
        reason = " ".join(reason.splitlines())
        if result != "PASS":
            return self.kill(idea, reason, debate=details)
        self.e.scribe.log(idea["market"], self.name, "PASS", reason, "PASS", idea_id=idea["id"], debate=details)
        return self.advance(idea, {"result": "PASS", "reason": reason})


class Banker(Stage):
    name = "BANKER"

    def write_ticket(self, idea, actor=None):
        self.check(idea, 3, actor)
        e = self.e
        if idea["decisions"].get("JUDGE", {}).get("result") != "PASS":
            raise PipelineError("BANKER requires JUDGE PASS")
        m = idea["market"]
        violation = e.entry_violation(m, idea)
        if violation:
            return self.kill(idea, violation)
        d = e.current["markets"][m]
        entry = positive(d.get("mid_price"))
        balance = e.equity()
        if entry is None or balance <= 0:
            return self.kill(idea, "Invalid entry price or paper balance")
        market_max = positive(d.get("max_leverage"))
        leverage = min(MAX_LEVERAGE, market_max) if market_max else MAX_LEVERAGE
        closed = e.state["closed_trades"]
        if closed and closed[-1]["net_pnl"] < 0:
            leverage = min(leverage, closed[-1]["leverage"])
        notional = balance * leverage
        self.advance(idea, {"result": "TICKET"})
        ticket = {
            "ticket_id": uuid.uuid4().hex,
            "idea_id": idea["id"],
            "issuer": "BANKER",
            "mode": "PAPER",
            "market": m,
            "symbol": d.get("symbol"),
            "side": "LONG",
            "entry_price": entry,
            "leverage": leverage,
            "balance": balance,
            "margin": balance,
            "notional_size": notional,
            "quantity": notional / entry,
            "stop_price": entry * (1.0 - STOP_PCT),
            "take_profit_tranches": [
                {"index": i + 1, "fraction": f, "target_pct": t, "price": entry * (1.0 + t)}
                for i, (f, t) in enumerate(TP_PLAN)
            ],
            "created_ms": e.current["timestamp_ms"],
            "scout": idea["scout"],
            "pipeline": list(idea["pipeline"]),
            "revenge": False,
        }
        ticket["signature"] = e.sign(ticket)
        e.issued[ticket["ticket_id"]] = copy.deepcopy(ticket)
        e.scribe.log(m, self.name, "TICKET", "Issued fixed-stop paper ticket with three take-profit tranches", "ISSUED", ticket=copy.deepcopy(ticket))
        return ticket


class Sniper(Stage):
    name = "SNIPER"

    def alert(self, ticket, reason):
        m = ticket.get("market") if isinstance(ticket, dict) else None
        tid = ticket.get("ticket_id") if isinstance(ticket, dict) else None
        self.e.state["counters"]["alerts"] += 1
        self.e.scribe.log(m if isinstance(m, str) else None, self.name, "BOSS_ALERT", reason, "NO_ACTION",
                          ticket_id=tid if isinstance(tid, str) else None)
        return False

    def execute(self, ticket, actor=None):
        e = self.e
        try:
            actor = self.name if actor is None else actor
            if actor != "SNIPER":
                raise PipelineError(f"Rule #5: {actor} cannot execute")
            if not isinstance(ticket, dict):
                raise PipelineError("Ticket is not an object")
            required = (
                "ticket_id", "idea_id", "issuer", "mode", "market", "symbol", "side",
                "entry_price", "leverage", "balance", "margin", "notional_size",
                "quantity", "stop_price", "take_profit_tranches", "created_ms",
                "scout", "pipeline", "signature",
            )
            missing = [k for k in required if k not in ticket or ticket[k] is None]
            if missing:
                raise PipelineError("Ticket missing fields: " + ", ".join(missing))
            if ticket["issuer"] != "BANKER":
                raise PipelineError("Ticket was not issued by BANKER")
            assert_paper(ticket["mode"])
            tid = ticket["ticket_id"]
            if not isinstance(tid, str) or tid not in e.issued:
                raise PipelineError("Unknown or already consumed BANKER ticket")
            if ticket != e.issued[tid] or not e.verify(ticket, "signature"):
                raise PipelineError("Ticket differs from the original signed BANKER ticket")
            m = ticket["market"]
            if m not in MARKETS:
                raise PipelineError("Unknown market")
            scout = MARKETS[m][0]
            if ticket["scout"] != scout or ticket["pipeline"] != [scout, "GUARD", "JUDGE", "BANKER"]:
                raise PipelineError("Rule #5: incomplete or invalid pipeline")
            if ticket["side"] != "LONG":
                raise PipelineError("Only LONG paper positions are supported")
            if e.current is None:
                raise PipelineError("No current market snapshot")
            ts = e.current["timestamp_ms"]
            if ticket["created_ms"] != ts or not e.fresh(ts):
                raise PipelineError("Ticket or live snapshot is stale")
            d = e.current["markets"].get(m) or {}
            live = positive(d.get("mid_price"))
            if live is None or d.get("symbol") != ticket["symbol"]:
                raise PipelineError("Live market price or symbol mismatch")
            entry = positive(ticket["entry_price"])
            stop = positive(ticket["stop_price"])
            size = positive(ticket["notional_size"])
            qty = positive(ticket["quantity"])
            lev = positive(ticket["leverage"])
            if None in (entry, stop, size, qty, lev):
                raise PipelineError("Invalid ticket price, size, leverage, or stop")
            if abs(live / entry - 1.0) > PRICE_TOLERANCE or live <= stop:
                raise PipelineError("Live price differs from ticket entry beyond tolerance")
            if not same(stop, entry * (1 - STOP_PCT)):
                raise PipelineError("Rule #2: stop must be exactly 0.30% below entry")
            violation = e.entry_violation(m, ticket)
            if violation:
                raise PipelineError(violation)
            balance = e.equity()
            if lev > MAX_LEVERAGE or balance <= 0:
                raise PipelineError("Leverage or balance is invalid")
            market_max = positive(d.get("max_leverage"))
            if market_max and lev > market_max:
                raise PipelineError("Leverage exceeds market maximum")
            if not same(ticket["balance"], balance) or not same(size, balance * lev):
                raise PipelineError("Ticket size does not match current whole paper balance")
            if not same(qty, size / entry) or not same(ticket["margin"], balance):
                raise PipelineError("Ticket quantity or margin mismatch")
            closed = e.state["closed_trades"]
            if closed and closed[-1]["net_pnl"] < 0 and lev > closed[-1]["leverage"]:
                raise PipelineError("Rule #6: sizing boost after a loss")
            expected_tp = [
                {"index": i + 1, "fraction": f, "target_pct": t, "price": entry * (1 + t)}
                for i, (f, t) in enumerate(TP_PLAN)
            ]
            if ticket["take_profit_tranches"] != expected_tp:
                raise PipelineError("Take-profit tranches differ from the required plan")
            violation = e.entry_violation(m, ticket)
            if violation:
                raise PipelineError(violation)
            if d.get("status") != "ok" or d.get("errors"):
                raise PipelineError("Live market data is partial or unavailable")
        except (PipelineError, PermissionError, KeyError, TypeError, ValueError, ZeroDivisionError) as ex:
            return self.alert(ticket, str(ex))

        fee = size * TAKER_FEE
        pipeline = list(ticket["pipeline"]) + ["SNIPER"]
        position = {
            "trade_id": tid,
            "idea_id": ticket["idea_id"],
            "mode": "PAPER",
            "market": m,
            "symbol": ticket["symbol"],
            "side": "LONG",
            "entry_price": entry,
            "mark_price": live,
            "leverage": lev,
            "margin": ticket["margin"],
            "notional_size": size,
            "quantity": qty,
            "remaining_quantity": qty,
            "stop_price": stop,
            "original_stop_price": stop,
            "take_profit_tranches": [dict(t, filled=False) for t in ticket["take_profit_tranches"]],
            "opened_at": iso(e.clock),
            "opened_ms": ts,
            "entry_fee": fee,
            "fees": fee,
            "realized_gross_pnl": 0.0,
            "realized_net_pnl": -fee,
            "unrealized_pnl": 0.0,
            "pipeline": pipeline + ["SCRIBE"],
        }
        e.state["fixed_stops"][tid] = stop
        e.state["cash"] -= fee
        e.state["fees_paid"] += fee
        e.state["open_positions"][m] = position
        e.state["counters"]["trades"] += 1
        del e.issued[tid]
        e.terminated.add(ticket["idea_id"])
        e.mark(m, live)
        e.scribe.log(m, "SNIPER", "OPEN", "Verified BANKER ticket and opened simulated long", "FILLED",
                     trade_id=tid, side="LONG", price=entry, quantity=qty, notional_size=size,
                     leverage=lev, stop_price=stop, fee=fee)
        e.scribe.log(m, "SCRIBE", "TRADE_RECORDED", "Completed all six pipeline stages", "RECORDED",
                     trade_id=tid, pipeline=position["pipeline"])
        e.state["markets"][m].update(status="OPEN", reason="Paper position opened")
        return True

    def add_to_position(self, market, *args, **kwargs):
        e = self.e
        p = e.state["open_positions"].get(market)
        if p and p["mark_price"] < p["entry_price"]:
            reason = "Rule #1: never add to a losing trade"
        elif p:
            reason = "Rule #3: never hold two trades on the same market"
        else:
            reason = "Positions can only be opened from a BANKER ticket"
        return self.alert({"market": market}, reason)

    def move_stop(self, market, new_stop):
        return self.alert({"market": market}, "Rule #2: never move a stop")

    def _close_piece(self, m, qty, price, event, reason, tranche=None):
        e = self.e
        p = e.state["open_positions"][m]
        qty = min(qty, p["remaining_quantity"])
        gross = qty * (price - p["entry_price"])
        fee = qty * price * TAKER_FEE
        allocated_entry_fee = p["entry_fee"] * (qty / p["quantity"])
        net = gross - fee - allocated_entry_fee
        p["remaining_quantity"] -= qty
        p["realized_gross_pnl"] += gross
        p["realized_net_pnl"] += net
        p["fees"] += fee
        e.state["cash"] += gross - fee
        e.state["gross_realized_pnl"] += gross
        e.state["fees_paid"] += fee
        if tranche is not None:
            tranche["filled"] = True
        e.scribe.log(m, "SNIPER", event, reason, "CLOSED" if p["remaining_quantity"] <= p["quantity"] * 1e-10 else "PARTIAL",
                     trade_id=p["trade_id"], price=price, quantity=qty,
                     remaining_quantity=max(0.0, p["remaining_quantity"]),
                     gross_pnl=gross, exit_fee=fee, allocated_entry_fee=allocated_entry_fee,
                     net_pnl=net, stop_price=p["original_stop_price"],
                     tranche=tranche["index"] if tranche else None)
        if p["remaining_quantity"] <= p["quantity"] * 1e-10:
            p["remaining_quantity"] = 0.0
            p["unrealized_pnl"] = 0.0
            p["closed_at"] = iso(e.clock)
            p["closed_ms"] = e.current["timestamp_ms"]
            p["exit_reason"] = reason
            p["gross_pnl"] = p["realized_gross_pnl"]
            p["net_pnl"] = p["realized_gross_pnl"] - p["fees"]
            e.state["closed_trades"].append(copy.deepcopy(p))
            del e.state["open_positions"][m]
            c = e.state["counters"]
            if p["net_pnl"] > 1e-10:
                c["wins"] += 1
                result = "WIN"
            elif p["net_pnl"] < -1e-10:
                c["losses"] += 1
                result = "LOSS"
            else:
                c["breakeven"] += 1
                result = "BREAKEVEN"
            if result == "LOSS" or event == "STOP_OUT":
                e.state["cooldowns"][m] = e.current["timestamp_ms"] + COOLDOWN_MS
            if result == "LOSS":
                biggest = e.state.get("biggest_loss")
                if biggest is None or p["net_pnl"] < biggest["net_pnl"]:
                    e.state["biggest_loss"] = {
                        "trade_id": p["trade_id"], "market": m, "net_pnl": p["net_pnl"],
                        "gross_pnl": p["gross_pnl"], "fees": p["fees"],
                        "reason": reason, "time": iso(e.clock),
                    }
            e.state["fixed_stops"].pop(p["trade_id"], None)
            e.scribe.log(m, "SCRIBE", "TRADE_CLOSED", reason, result, trade_id=p["trade_id"],
                         gross_pnl=p["gross_pnl"], fees=p["fees"], net_pnl=p["net_pnl"],
                         cooldown_until=iso(e.state["cooldowns"][m]) if m in e.state["cooldowns"] else None)

    def monitor(self):
        e = self.e
        for m in list(e.state["open_positions"]):
            p = e.state["open_positions"][m]
            d = e.current["markets"].get(m) or {}
            price = positive(d.get("mid_price"))
            if price is None or d.get("symbol") != p["symbol"]:
                self.alert({"market": m}, "Cannot monitor paper position: missing price or symbol mismatch")
                continue
            fixed = e.state["fixed_stops"].get(p["trade_id"], p["original_stop_price"])
            if not same(p["stop_price"], fixed) or not same(p["original_stop_price"], fixed):
                self.alert({"market": m}, "Rule #2: stop discrepancy detected; monitoring the original immutable stop")
                p["stop_price"] = fixed
                p["original_stop_price"] = fixed
            e.mark(m, price)
            bf = d.get("candle_backfill")
            missed_stop = None
            since = p.get("last_monitored_ms", p["opened_ms"])
            if isinstance(bf, dict) and bf.get("symbol") == p["symbol"] and bf.get("source") == "Hyperliquid candleSnapshot 1m":
                for row in bf.get("points") or []:
                    if not isinstance(row, list) or len(row) < 4:
                        continue
                    t, low = num(row[0]), positive(row[3])
                    if t is None or low is None:
                        continue
                    # Only candles entirely after entry and not previously monitored.
                    if t - MINUTE >= max(since, p["opened_ms"]) and t <= e.current["timestamp_ms"] and low <= fixed:
                        missed_stop = (int(t), low)
                        break
            p["last_monitored_ms"] = e.current["timestamp_ms"]
            if missed_stop is not None and price > fixed:
                self._close_piece(m, p["remaining_quantity"], fixed, "STOP_OUT",
                                  f"Stop hit during feed gap: candle ending {iso(missed_stop[0])} low {missed_stop[1]:.8g} <= fixed stop {fixed:.8g}")
                continue
            if price <= fixed:
                self._close_piece(m, p["remaining_quantity"], price, "STOP_OUT",
                                  f"Stop hit: mid {price:.8g} <= fixed stop {fixed:.8g}")
                continue
            # At most one tranche per snapshot, even if price gaps through several targets.
            for t in p["take_profit_tranches"]:
                if not t["filled"]:
                    if price >= t["price"]:
                        qty = p["remaining_quantity"] if t["index"] == len(TP_PLAN) else p["quantity"] * t["fraction"]
                        self._close_piece(m, qty, price, "TAKE_PROFIT",
                                          f"Take-profit tranche {t['index']} reached +{t['target_pct']:.2%}", t)
                    break


class Engine:
    def __init__(self, feed=FEED, state=STATE, ledger=LEDGER, starting_balance=1000.0,
                 replay=False, persist=True):
        assert_paper()
        self.feed = FeedTailer(feed)
        self.state_path = Path(state)
        self.ledger_path = Path(ledger)
        self.replay = replay
        self.persist = persist
        paths = [Path(feed).resolve(), self.state_path.resolve(), self.ledger_path.resolve()]
        if len(set(paths)) != 3:
            raise ValueError("Feed, state, and ledger paths must be distinct")
        sb = positive(starting_balance)
        if sb is None:
            raise ValueError("Starting balance must be a positive finite number")
        self.key = secrets.token_bytes(32)  # ephemeral integrity key for simulated tickets only
        self.current = None
        self.clock = wall_ms()
        self.issued = {}
        self.terminated = set()
        self.scribe = Scribe(self)
        self.scouts = {n: Scout(self, n) for n in SCOUTS}
        self.guard = Guard(self)
        self.judge = Judge(self)
        self.banker = Banker(self)
        self.sniper = Sniper(self)
        self.initialized_feed = False

        if persist and self.state_path.exists():
            with self.state_path.open() as f:
                self.state = json.load(f)
            if self.state.get("mode") != "PAPER" or self.state.get("schema_version") != 1:
                raise RuntimeError("Existing state is not a valid paper account; refusing to overwrite it")
            if not same(self.state.get("starting_balance"), sb):
                print("Preserving existing paper account; original starting balance "
                      + str(self.state["starting_balance"]), flush=True)
            self.flush_events()
        else:
            if persist and self.ledger_path.exists() and self.ledger_path.stat().st_size:
                raise RuntimeError("Ledger exists without paper state; refusing to mix accounts")
            self.state = {
                "schema_version": 1,
                "mode": "PAPER",
                "paper_only": True,
                "NO_REAL_ORDERS_UNTIL": NO_REAL_ORDERS_UNTIL,
                "created_at": iso(self.clock),
                "updated_at": iso(self.clock),
                "starting_balance": sb,
                "cash": sb,
                "available_cash": sb,
                "equity": sb,
                "gross_realized_pnl": 0.0,
                "fees_paid": 0.0,
                "net_realized_pnl": 0.0,
                "unrealized_pnl": 0.0,
                "open_positions": {},
                "closed_trades": [],
                "fixed_stops": {},
                "cooldowns": {},
                "markets": {},
                "biggest_loss": None,
                "counters": {
                    "total_ideas": 0, "drops": 0, "kills": 0, "trades": 0,
                    "wins": 0, "losses": 0, "breakeven": 0, "alerts": 0, "ledger_events": 0,
                },
                "last_feed_ms": None,
                "pending_events": [],
                "runtime": {},
            }

    def sign(self, obj):
        raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        return hmac.new(self.key, raw, hashlib.sha256).hexdigest()

    def seal(self, idea):
        idea.pop("seal", None)
        idea["seal"] = self.sign(idea)

    def verify(self, obj, field="seal"):
        try:
            sig = obj.get(field)
            body = {k: v for k, v in obj.items() if k != field}
            return isinstance(sig, str) and hmac.compare_digest(sig, self.sign(body))
        except (TypeError, ValueError):
            return False

    def fresh(self, ts):
        if self.replay:
            return True
        age = wall_ms() - ts
        return -5000 <= age <= STALE_MS

    def mark(self, m, price):
        p = self.state["open_positions"].get(m)
        if p:
            p["mark_price"] = price
            p["unrealized_pnl"] = p["remaining_quantity"] * (price - p["entry_price"])

    def equity(self):
        return self.state["cash"] + sum(p["unrealized_pnl"] for p in self.state["open_positions"].values())

    def entry_violation(self, m, idea):
        positions = self.state["open_positions"]
        d = self.current["markets"].get(m) or {}
        if m in positions:
            p = positions[m]
            price = positive(d.get("mid_price")) or p["mark_price"]
            if price < p["entry_price"]:
                return "Rule #1: never add to a losing trade; Rule #3: market already has an open position"
            return "Rule #3: never hold two trades on the same market"
        ts = self.current["timestamp_ms"]
        if not self.feed.watched(m, ts):
            return "Rule #4: market has not been watched for 60 continuous minutes"
        if idea.get("scout") != MARKETS[m][0]:
            return "Rule #5: invalid or non-independent scout"
        if idea.get("revenge"):
            return "Rule #6: never trade to win back the last loss"
        until = self.state["cooldowns"].get(m, 0)
        if ts < until or (not self.replay and wall_ms() < until):
            return f"Rule #6: loss cooldown active until {iso(until)}"
        if positions:
            return "Capital limit: whole paper balance is already allocated to another market"
        if self.equity() <= 0:
            return "Paper equity is exhausted"
        return None

    def run_idea(self, idea):
        try:
            guarded = self.guard.review(idea)
            if guarded is None:
                return False
            judged = self.judge.review(guarded)
            if judged is None:
                return False
            ticket = self.banker.write_ticket(judged)
            if ticket is None:
                return False
            return self.sniper.execute(ticket)
        except PipelineError as ex:
            self.scribe.log(idea.get("market") if isinstance(idea, dict) else None,
                            "SCRIBE", "BOSS_ALERT", str(ex), "NO_ACTION")
            return False

    def process(self, rec, allow_entries=True):
        self.current = rec
        ts = rec["timestamp_ms"]
        self.clock = ts if self.replay else wall_ms()
        self.feed.observe(rec)
        last = self.state.get("last_feed_ms")
        if last is not None and ts <= last:
            return
        self.state["last_feed_ms"] = ts
        self.sniper.monitor()
        if not allow_entries:
            self.refresh_market_status()
            return

        def priority(m):
            met = metrics(self.feed, m, ts)
            return -(met["S"] if met and met["S"] is not None else -1)

        for m in sorted(MARKETS, key=priority):
            idea = self.scouts[MARKETS[m][0]].scan(m)
            if idea is not None:
                self.run_idea(idea)
        self.issued.clear()
        self.terminated.clear()

    def refresh_market_status(self):
        if self.current is None:
            return
        ts = self.current["timestamp_ms"]
        for m, (agent, _) in MARKETS.items():
            d = self.current["markets"].get(m) or {}
            met = metrics(self.feed, m, ts)
            old = self.state["markets"].get(m, {})
            watched = self.feed.watched(m, ts)
            info = dict(old)
            info.update({
                "agent": agent,
                "symbol": d.get("symbol"),
                "mid_price": positive(d.get("mid_price")),
                "watch_minutes": round(self.feed.watch_minutes(m, ts), 2),
                "watch_ready": watched,
                "watch_started": iso(self.feed.watch_start[m]) if self.feed.watch_start[m] else None,
                "backfill": self.feed.backfill_info.get(m),
                "buyer_source": met.get("buyer_source") if met else None,
                "S": met["S"] if met else None,
                "components": met["components"] if met else None,
            })
            if not watched:
                info.update(status="WATCHING", reason=f"Rule #4: watched {info['watch_minutes']:.2f}/60 continuous minutes")
            elif not self.fresh(ts):
                info.update(status="STALE", reason="Feed snapshot is stale or in the future; no new idea")
            elif not old or old.get("status") in ("WATCHING", "STALE", None):
                info.update(status="WAIT", reason="Waiting for next fresh feed snapshot")
            self.state["markets"][m] = info

    def tick(self):
        before = copy.deepcopy(self.state)
        try:
            records = self.feed.read()
            if not self.initialized_feed:
                # Rebuild watch history on startup without opening retrospective trades.
                last = self.state.get("last_feed_ms")
                for i, rec in enumerate(records):
                    newest = i == len(records) - 1
                    if last is None:
                        if newest:
                            self.process(rec, allow_entries=True)
                        else:
                            self.feed.observe(rec)
                    elif rec["timestamp_ms"] > last:
                        self.process(rec, allow_entries=newest)
                    else:
                        self.feed.observe(rec)
                        self.current = rec
                self.initialized_feed = True
            else:
                for i, rec in enumerate(records):
                    self.process(rec, allow_entries=(i == len(records) - 1))
            self.refresh_market_status()
            self.save()
        except Exception:
            if self.persist and self.state_path.exists():
                with self.state_path.open() as f:
                    self.state = json.load(f)
            else:
                self.state = before
            self.feed = FeedTailer(self.feed.path)
            self.current = None
            self.initialized_feed = False
            self.issued.clear()
            self.terminated.clear()
            raise

    def flush_events(self):
        pending = self.state.get("pending_events", [])
        if not pending:
            return
        if not self.persist:
            self.state["pending_events"] = []
            return
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
        start = self.state.get("pending_ledger_offset", 0)
        existing = set()
        if self.ledger_path.exists():
            with self.ledger_path.open("rb+") as f:
                size = f.seek(0, os.SEEK_END)
                if start > size:
                    raise RuntimeError("SCRIBE ledger is shorter than the saved offset")
                f.seek(start)
                tail = f.read()
                if tail and not tail.endswith(b"\n"):
                    cut = tail.rfind(b"\n") + 1
                    f.truncate(start + cut)
                    tail = tail[:cut]
                for line in tail.splitlines():
                    if line.strip():
                        existing.add(json.loads(line)["event_id"])
        with self.ledger_path.open("a") as f:
            for entry in pending:
                if entry["event_id"] not in existing:
                    f.write(json.dumps(entry, separators=(",", ":"), allow_nan=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self.state["pending_events"] = []
        self.state.pop("pending_ledger_offset", None)
        atomic_json(self.state_path, self.state)

    def save(self, runtime_status=None):
        s = self.state
        if s.get("pending_events") and "pending_ledger_offset" in s:
            self.flush_events()
        unrealized = sum(p["unrealized_pnl"] for p in s["open_positions"].values())
        s["unrealized_pnl"] = unrealized
        s["equity"] = s["cash"] + unrealized
        s["net_realized_pnl"] = s["gross_realized_pnl"] - s["fees_paid"]
        reserved = sum(p["margin"] for p in s["open_positions"].values())
        s["available_cash"] = max(0.0, s["cash"] - reserved)
        s["updated_at"] = iso(self.clock if self.replay else wall_ms())
        c = s["counters"]
        for k in ("total_ideas", "kills", "trades", "wins", "losses"):
            s[k] = c[k]
        s["summary"] = {
            "equity": s["equity"], "cash": s["cash"],
            "open_positions": list(s["open_positions"]),
            "total_ideas": c["total_ideas"], "drops": c["drops"], "kills": c["kills"],
            "trades": c["trades"], "wins": c["wins"], "losses": c["losses"],
            "biggest_loss": s["biggest_loss"],
            "markets": {m: {"S": v.get("S"), "watch_minutes": v.get("watch_minutes")}
                        for m, v in s["markets"].items()},
        }
        latest = self.feed.latest
        s["feed_status"] = {
            "last_feed_time": iso(latest["timestamp_ms"]) if latest else None,
            "fresh": self.fresh(latest["timestamp_ms"]) if latest else False,
            "parse_errors": self.feed.errors,
            "last_parse_error": self.feed.last_error,
        }
        runtime = s.setdefault("runtime", {})
        runtime["pid"] = os.getpid()
        runtime["heartbeat"] = s["updated_at"]
        runtime["ticks"] = runtime.get("ticks", 0) + 1
        runtime["status"] = runtime_status or "running"
        if not self.persist:
            return
        if s["pending_events"]:
            s["pending_ledger_offset"] = self.ledger_path.stat().st_size if self.ledger_path.exists() else 0
        atomic_json(self.state_path, s)
        self.flush_events()


class InstanceLock:
    def __init__(self, path):
        self.path = Path(path)
        self.f = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.f = self.path.open("a+")
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.f.close()
            raise SystemExit("Another paper fund engine is already running.")
        self.f.seek(0)
        self.f.truncate()
        self.f.write(str(os.getpid()) + "\n")
        self.f.flush()
        return self

    def __exit__(self, *args):
        if self.f:
            fcntl.flock(self.f, fcntl.LOCK_UN)
            self.f.close()


def replay_feed(path=FEED, starting_balance=1000.0):
    e = Engine(feed=path, state=Path(str(path) + ".replay-state"),
               ledger=Path(str(path) + ".replay-ledger"),
               starting_balance=starting_balance, replay=True, persist=False)
    events = []
    records = e.feed.read()
    for rec in records:
        e.process(rec)
        events.extend(e.state["pending_events"])
        e.state["pending_events"] = []
    e.save()
    return e, events, len(records)


def status_line(e):
    s = e.state
    parts = []
    for m in MARKETS:
        v = s["markets"].get(m, {})
        score = v.get("S")
        parts.append(f"{m}:watch={v.get('watch_minutes', 0):.1f}m,S={score:.3f}" if score is not None
                     else f"{m}:watch={v.get('watch_minutes', 0):.1f}m,S=n/a")
    c = s["counters"]
    return (f"{iso(wall_ms())} PAPER equity_usd={s['equity']:.2f} ideas={c['total_ideas']} "
            f"kills={c['kills']} trades={c['trades']} open={len(s['open_positions'])} | " + " ".join(parts))


def aligned_delay(e, interval):
    """Sleep until shortly after the next expected poller write."""
    if interval != 60:
        return interval
    latest = e.feed.latest
    if not latest:
        return interval
    now = wall_ms()
    duration = 5000
    if latest.get("completed_ms") is not None:
        duration = max(0, min(30000, latest["completed_ms"] - latest["timestamp_ms"]))
    phase = latest["timestamp_ms"] + duration + 3000
    period = 60000
    steps = math.floor((now - phase) / period) + 1
    target = phase + steps * period
    delay = (target - now) / 1000.0
    if delay < 5:
        delay += 60
    return delay


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--interval", type=float, default=60)
    ap.add_argument("--starting-balance", type=float, default=None,
                    help="Starting paper equity for a new account (default: 1000.0)")
    ap.add_argument("--feed", type=Path, default=FEED)
    ap.add_argument("--state", type=Path, default=STATE)
    ap.add_argument("--ledger", type=Path, default=LEDGER)
    ap.add_argument("--replay", action="store_true", help="Read-only dry-run replay; writes no account files")
    ap.add_argument("--mode", default="PAPER", help="Only PAPER is permitted")
    a = ap.parse_args(argv)
    try:
        assert_paper(a.mode)
    except PermissionError as ex:
        ap.error(str(ex))
    if not math.isfinite(a.interval) or a.interval <= 0:
        ap.error("--interval must be positive and finite")
    if a.replay:
        e, events, n = replay_feed(a.feed, 1000.0 if a.starting_balance is None else a.starting_balance)
        print(f"Read-only replay of {n} records; {len(events)} simulated events")
        print(status_line(e))
        return 0

    lock_path = LOCK if a.state.resolve() == STATE.resolve() else Path(str(a.state) + ".lock")
    with InstanceLock(lock_path):
        starting = a.starting_balance
        if starting is None:
            starting = 1000.0
            if a.state.exists():
                with a.state.open() as f:
                    starting = json.load(f)["starting_balance"]
        e = Engine(a.feed, a.state, a.ledger, starting_balance=starting)
        stopping = {"value": False}

        def stop(signum, frame):
            stopping["value"] = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGHUP, stop)
        print(f"{iso(wall_ms())} Starting paper-only engine pid={os.getpid()}; "
              f"real orders locked through {NO_REAL_ORDERS_UNTIL}", flush=True)
        while not stopping["value"]:
            try:
                e.tick()
                print(status_line(e), flush=True)
            except Exception:
                traceback.print_exc()
                if not a.loop:
                    raise
            if not a.loop:
                break
            delay = aligned_delay(e, a.interval)
            start_wait = time.time()
            end = start_wait + delay
            previous_wait = start_wait
            while not stopping["value"] and time.time() < end:
                time.sleep(min(1.0, max(0.0, end - time.time())))
                now = time.time()
                if now - previous_wait > 15 or now < previous_wait - 5:
                    break  # host resumed or clock changed; refresh immediately
                previous_wait = now
                try:
                    size = e.feed.path.stat().st_size
                except OSError:
                    size = e.feed.offset
                if size != e.feed.offset and now - start_wait >= 2:
                    latest_ts = e.feed.latest["timestamp_ms"] if e.feed.latest else None
                    if latest_ts is None or wall_ms() - latest_ts >= 55_000:
                        break
        if stopping["value"]:
            e.save(runtime_status="stopped")
            print(f"{iso(wall_ms())} Paper engine stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
