#!/usr/bin/env python3
"""Read-only Hyperliquid market poller. No keys, no exchange or order calls."""
import argparse
import gzip
import math
import signal
import traceback
import fcntl
import json
import os
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
import hl_transport as websocket
from hl_transport import ReadOnlyInfo
from hl_timezone import new_york

BASE = Path(__file__).resolve().parent / "data"
FEED = BASE / "hyperliquid_feed.jsonl"
LATEST = BASE / "hyperliquid_latest.json"
TRADE_CACHE = BASE / "hl_trades_cache.json.gz"
TZ = new_york()
HOUR = 3_600_000
MINUTE = 60_000

MARKETS = [
    ("HUNTER", "BTC"), ("HUNTER", "ETH"), ("HUNTER", "SOL"),
    ("ORACLE", "NVDA"), ("ORACLE", "TSLA"), ("ORACLE", "AAPL"),
    ("ORACLE", "MU"), ("ORACLE", "SP500"), ("MINER", "GOLD"),
]

def iso(ms):
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, TZ).isoformat(timespec="milliseconds")

def now_ms():
    return int(time.time() * 1000)

def parse_ms(value):
    try:
        d = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return int(d.timestamp() * 1000) if d.tzinfo else None
    except (AttributeError, TypeError, ValueError):
        return None

def num(v):
    return None if v is None else float(v)

def retry(fn, attempts=3):
    last = None
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:
            last = e
            if i + 1 < attempts:
                time.sleep(1.5 * (i + 1))
    raise last

class TradeStream:
    """Public, unauthenticated trade subscription; only sends subscribe and ping messages."""
    def __init__(self, cache_path=None):
        self.lock = threading.RLock()
        self.trades = {}
        self.ws = None
        self.stopped = threading.Event()
        self.connected = threading.Event()
        self.events = []
        self.started_ms = now_ms()
        self.cache_path = Path(cache_path) if cache_path else None
        self.last_message_ms = now_ms()
        self.participants = {}
        self.queried = {}
        self.coverage = {}
        self.backfill_stats = {}
        self.backfill_wake = threading.Event()

    def event(self, name, **extra):
        with self.lock:
            self.events.append({"time": iso(now_ms()), "event": name, **extra})
            cutoff = now_ms() - 2 * HOUR
            self.events = [e for e in self.events if (parse_ms(e.get("time")) or 0) >= cutoff][-200:]

    def add(self, trades):
        added = 0
        with self.lock:
            for t in trades:
                coin = t.get("coin")
                if coin not in self.trades:
                    continue
                try:
                    tm = int(t["time"])
                    size = float(t["sz"])
                    price = float(t["px"])
                except (KeyError, TypeError, ValueError):
                    continue
                if t.get("side") not in ("A", "B") or not math.isfinite(size) or not math.isfinite(price) or size <= 0 or price <= 0:
                    continue
                key = (tm, t.get("tid"), t.get("hash"))
                # Trade IDs identify the same fill across websocket, REST, and public fills.
                if t.get("tid") is not None:
                    key = (tm, t.get("tid"))
                if key not in self.trades[coin]:
                    self.trades[coin][key] = {
                        "coin": coin, "time": tm, "tid": t.get("tid"), "hash": t.get("hash"),
                        "side": t["side"], "sz": str(t["sz"]), "px": str(t["px"]),
                    }
                    added += 1
                for u in t.get("users") or []:
                    if isinstance(u, str):
                        p = self.participants.setdefault(u, {"count": 0, "coins": set(), "seen": tm})
                        p["count"] += 1
                        p["coins"].add(coin)
                        p["seen"] = max(p["seen"], tm)
            if len(self.participants) > 2000:
                keep = sorted(self.participants, key=lambda u: self.participants[u]["seen"], reverse=True)[:1000]
                self.participants = {u: self.participants[u] for u in keep}
        return added

    def load(self):
        if not self.cache_path or not self.cache_path.exists():
            return
        try:
            with gzip.open(self.cache_path, "rt") as f:
                data = json.load(f)
            cutoff = now_ms() - HOUR - 2 * MINUTE
            restored = 0
            for coin, rows in data.get("trades", {}).items():
                if coin in self.trades:
                    batch = [
                        {"coin": coin, "time": r[0], "tid": r[1], "hash": r[2],
                         "side": r[3], "sz": r[4], "px": r[5]}
                        for r in rows if r[0] >= cutoff
                    ]
                    restored += self.add(batch)
            print(f"Restored {restored} persisted trades from {self.cache_path.name}", flush=True)
        except Exception as e:
            print(f"Could not restore trade cache: {e}", flush=True)

    def save(self):
        if not self.cache_path:
            return
        cutoff = now_ms() - HOUR - 2 * MINUTE
        with self.lock:
            data = {"saved_at": iso(now_ms()), "trades": {}}
            for coin, bucket in self.trades.items():
                for k in [k for k, t in bucket.items() if t["time"] < cutoff]:
                    del bucket[k]
                data["trades"][coin] = [
                    [t["time"], t.get("tid"), t.get("hash"), t["side"], t["sz"], t["px"]]
                    for t in bucket.values()
                ]
        tmp = self.cache_path.with_name(self.cache_path.name + f".{os.getpid()}.tmp")
        try:
            with gzip.open(tmp, "wt", compresslevel=3) as f:
                json.dump(data, f, separators=(",", ":"))
            os.replace(tmp, self.cache_path)
        finally:
            if tmp.exists():
                tmp.unlink()

    def start(self, coins):
        self.trades = {c: {} for c in coins}
        self.load()
        threading.Thread(target=self.run, daemon=True).start()
        threading.Thread(target=self.ping, daemon=True).start()
        self.connected.wait(timeout=5)

    def reconnect(self, reason):
        ws = self.ws
        self.connected.clear()
        self.event("reconnect_requested", detail=reason)
        self.last_message_ms = now_ms()
        if ws:
            try:
                ws.close()
            except Exception:
                pass

    def run(self):
        while not self.stopped.is_set():
            def on_open(ws):
                self.last_message_ms = now_ms()
                self.connected.set()
                self.event("connected")
                for c in list(self.trades):
                    ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": c}}))

            def on_message(ws, message):
                self.last_message_ms = now_ms()
                try:
                    m = json.loads(message)
                    if m.get("channel") == "trades":
                        self.add(m.get("data") or [])
                    elif m.get("channel") == "error":
                        self.event("error", detail=str(m.get("data")))
                except Exception as e:
                    self.event("message_error", detail=str(e))

            def on_close(ws, *args):
                self.connected.clear()
                if not self.stopped.is_set():
                    self.event("disconnected")

            def on_error(ws, error):
                self.event("error", detail=str(error))

            self.ws = websocket.WebSocketApp(
                "wss://api.hyperliquid.xyz/ws",
                on_open=on_open, on_message=on_message, on_close=on_close, on_error=on_error,
            )
            try:
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as e:
                self.event("error", detail=str(e))
            self.connected.clear()
            self.stopped.wait(2)

    def ping(self):
        previous = now_ms()
        while not self.stopped.wait(10):
            now = now_ms()
            jumped = now - previous > 30_000 or now < previous - 5000
            previous = now
            try:
                if jumped:
                    self.reconnect("clock gap or host resume")
                elif self.connected.is_set() and now - self.last_message_ms > 75_000:
                    self.reconnect("websocket received no messages for 75 seconds")
                elif self.connected.is_set() and self.ws:
                    self.ws.send(json.dumps({"method": "ping"}))
            except Exception:
                self.reconnect("websocket heartbeat failed")

    def snapshot(self, coin, start, end):
        with self.lock:
            bucket = self.trades.get(coin, {})
            # Retain a full hour even when querying a shorter recent window.
            cutoff = min(start, now_ms() - HOUR - 2 * MINUTE)
            for k in [k for k, t in bucket.items() if t["time"] < cutoff]:
                del bucket[k]
            return [t for t in bucket.values() if start <= t["time"] <= end]

    def backfill_loop(self, info):
        """Recover actual historical trades from public fills of observed market participants."""
        while not self.stopped.is_set():
            self.backfill_wake.wait(timeout=60)
            self.backfill_wake.clear()
            if self.stopped.is_set():
                break
            for _ in range(4):
                now = now_ms()
                with self.lock:
                    needy = {c for c, v in self.coverage.items() if v is None or v < 0.70}
                    if not needy:
                        break
                    candidates = []
                    for u, p in self.participants.items():
                        if now - self.queried.get(u, 0) < 30 * MINUTE:
                            continue
                        overlap = p["coins"] & needy
                        if overlap:
                            candidates.append((len(overlap) * 10 + min(p["count"], 100), u))
                    if not candidates:
                        break
                    _, user = max(candidates)
                    self.queried[user] = now
                try:
                    fills = info.post("/info", {
                        "type": "userFillsByTime", "user": user,
                        "startTime": now - HOUR, "endTime": now,
                    })
                    if not isinstance(fills, list):
                        raise ValueError("unexpected fills response")
                    recovered = []
                    for f in fills:
                        if f.get("coin") not in self.trades or f.get("side") not in ("A", "B"):
                            continue
                        if not isinstance(f.get("crossed"), bool):
                            continue
                        side = f["side"]
                        if not f["crossed"]:
                            side = "A" if side == "B" else "B"
                        recovered.append({
                            "coin": f["coin"], "time": f["time"], "tid": f.get("tid"),
                            "hash": f.get("hash"), "side": side, "sz": f["sz"], "px": f["px"],
                        })
                    added = self.add(recovered)
                    self.backfill_stats["requests"] = self.backfill_stats.get("requests", 0) + 1
                    self.backfill_stats["trades_added"] = self.backfill_stats.get("trades_added", 0) + added
                    # Large responses consume more API weight; pause to respect rate limits.
                    pause = 3.0 + len(fills) / 200.0
                except Exception as e:
                    self.backfill_stats["last_error"] = str(e)
                    pause = 30.0
                if self.stopped.wait(pause):
                    break
            with self.lock:
                cutoff = now_ms() - HOUR
                self.queried = {u: t for u, t in self.queried.items() if t >= cutoff}

    def stop(self):
        self.stopped.set()
        self.backfill_wake.set()
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass
        try:
            self.save()
        except Exception as e:
            print(f"Could not save trade cache: {e}", flush=True)

def fetch_ctx(info, dex):
    if dex == "":
        return retry(info.meta_and_asset_ctxs)
    return retry(lambda: info.post("/info", {"type": "metaAndAssetCtxs", "dex": dex}))

def index_ctx(data):
    meta, ctxs = data
    return {u["name"]: (u, c) for u, c in zip(meta["universe"], ctxs)}

def resolve(info):
    dexs = retry(info.perp_dexs)
    names = ["" if d is None else d["name"] for d in dexs]
    cache, errors = {}, {}
    for dex in names:
        try:
            cache[dex] = index_ctx(fetch_ctx(info, dex))
        except Exception as e:
            errors[dex] = str(e)
    mapping = {}
    for agent, alias in MARKETS:
        candidates = []
        for dex, markets in cache.items():
            for coin, (u, c) in markets.items():
                base = coin.split(":")[-1]
                if base == alias and not u.get("isDelisted") and c.get("midPx") is not None:
                    candidates.append((dex, coin, float(c.get("dayNtlVlm") or 0)))
        note = None
        if not candidates and alias == "GOLD":
            for dex, markets in cache.items():
                for coin, (u, c) in markets.items():
                    if coin == "PAXG" and not u.get("isDelisted") and c.get("midPx") is not None:
                        candidates.append((dex, coin, float(c.get("dayNtlVlm") or 0)))
                        note = "Fallback: PAXG is a gold-backed token, not the same instrument as gold."
        if not candidates:
            reason = "No live Hyperliquid perpetual market with an exact matching symbol was found."
            if errors:
                reason += " Some dexes could not be queried: " + json.dumps(errors)
            mapping[alias] = {"agent": agent, "alias": alias, "symbol": None, "status": "unavailable", "reason": reason}
            continue
        candidates.sort(key=lambda x: x[2], reverse=True)
        dex, coin, _ = candidates[0]
        mapping[alias] = {
            "agent": agent, "alias": alias, "symbol": coin, "dex": dex or "main",
            "dex_param": dex, "status": "ok",
            "alternatives": [x[1] for x in candidates[1:]],
        }
        if note:
            mapping[alias]["note"] = note
    return mapping, cache, errors

def pull_market(info, stream, m, cache, ctx_errors, ts, include_backfill=False):
    rec = {k: v for k, v in m.items() if k != "dex_param"}
    fields = ["mid_price", "volume_1h", "buy_volume_1h", "sell_volume_1h", "funding", "open_interest"]
    if m["status"] != "ok":
        rec.update({f: None for f in fields})
        return rec
    coin, dex = m["symbol"], m["dex_param"]
    rec.update({f: None for f in fields})
    errors = {}

    if dex in ctx_errors:
        errors["asset_context"] = ctx_errors[dex]
    else:
        pair = cache.get(dex, {}).get(coin)
        if pair is None:
            errors["asset_context"] = "Symbol missing from asset context response"
        else:
            u, c = pair
            rec["mid_price"] = num(c.get("midPx"))
            rec["funding"] = num(c.get("funding"))
            rec["open_interest"] = num(c.get("openInterest"))
            rec["mark_price"] = num(c.get("markPx"))
            rec["oracle_price"] = num(c.get("oraclePx"))
            rec["volume_24h_usd"] = num(c.get("dayNtlVlm"))
            rec["max_leverage"] = u.get("maxLeverage")
            if rec["open_interest"] is not None and rec["mark_price"] is not None:
                rec["open_interest_usd"] = rec["open_interest"] * rec["mark_price"]
            if u.get("isDelisted"):
                errors["asset_context"] = "Market is now delisted"
            for f in ("mid_price", "funding", "open_interest"):
                if rec[f] is None:
                    errors[f] = "Field missing from asset context"

    # Exact 60-minute window consisting of the 60 most recent completed 1-minute candles.
    end = (ts // MINUTE) * MINUTE
    start = end - HOUR
    candles = []
    try:
        fetch_start = start - HOUR if include_backfill else start
        published = getattr(stream, "published_candles", None)
        if published is None:
            published = {}
            try:
                stream.published_candles = published
            except AttributeError:
                pass
        previous_published = published.get(coin)
        # On the first successful pull after startup, cover any existing paper
        # position from its last contiguous monitored candle.
        if previous_published is None:
            try:
                saved = json.loads((BASE / "paper_state.json").read_text())
                for position in (saved.get("open_positions") or {}).values():
                    if position.get("symbol") == coin:
                        since = position.get("candle_coverage_ms", position.get("opened_ms"))
                        if isinstance(since, (int, float)) and not isinstance(since, bool):
                            since = int(since) // MINUTE * MINUTE
                            fetch_start = min(fetch_start, max(since, end - 4990 * MINUTE))
            except (OSError, ValueError, TypeError, AttributeError):
                pass
        if previous_published is not None and previous_published < fetch_start:
            fetch_start = max(previous_published, end - 4990 * MINUTE)
        # Include the current, still-forming minute for position protection.
        # Volume and flow calculations below continue to use completed candles only.
        raw_candles = retry(lambda: info.post("/info", {
            "type": "candleSnapshot",
            "req": {"coin": coin, "interval": "1m", "startTime": fetch_start, "endTime": ts},
        }))
        all_candles = {c["t"]: c for c in raw_candles if fetch_start <= c["t"] < end}
        monitor_start = fetch_start
        if previous_published is not None and not include_backfill:
            monitor_start = max(fetch_start, min(previous_published, end - 2 * MINUTE))
        monitor_points = []
        for c in sorted(raw_candles, key=lambda x: x["t"]):
            if monitor_start <= c["t"] <= ts:
                try:
                    o, h, l, cl = (float(c[k]) for k in ("o", "h", "l", "c"))
                except (KeyError, TypeError, ValueError):
                    errors["candles_1m"] = "Invalid monitoring candle"
                    continue
                if not all(math.isfinite(v) and v > 0 for v in (o, h, l, cl)) or l > h:
                    errors["candles_1m"] = "Invalid monitoring candle"
                    continue
                monitor_points.append([int(c["t"]), o, h, l, cl])
        rec["candles_1m"] = {
            "source": "Hyperliquid candleSnapshot 1m",
            "symbol": coin,
            "columns": ["open_time_ms", "open", "high", "low", "close"],
            "points": monitor_points,
        }
        candles = [all_candles[t] for t in sorted(all_candles) if start <= t < end]
        vol = sum(float(c["v"]) for c in candles)
        rec["volume_1h"] = vol
        rec["volume_1h_usd_approx"] = sum(float(c["v"]) * (float(c["h"]) + float(c["l"]) + float(c["c"])) / 3 for c in candles)
        rec["volume_1h_window"] = {
            "start": iso(start), "end": iso(end), "interval": "1m",
            "candles_returned": len(candles),
            "method": "Sum of base-asset volume over the 60 most recent completed 1-minute candles.",
        }
        rec["candle_trade_count_1h"] = sum(int(c.get("n") or 0) for c in candles)
        if candles:
            rec["candle_open_1h"] = float(candles[0]["o"])
            rec["candle_close_1h"] = float(candles[-1]["c"])
        up = sum(float(c["v"]) for c in candles if float(c["c"]) > float(c["o"]))
        down = sum(float(c["v"]) for c in candles if float(c["c"]) < float(c["o"]))
        flat = sum(float(c["v"]) for c in candles if float(c["c"]) == float(c["o"]))
        rec["candle_direction_volume_1h_estimate"] = {
            "up_candle_volume": up, "down_candle_volume": down, "flat_candle_volume": flat,
            "note": "Proxy only, classified by candle close versus open; not actual taker buy/sell volume.",
        }
        if include_backfill:
            points = []
            for close_time in range(start, end + MINUTE, MINUTE):
                window = [all_candles.get(t) for t in range(close_time - HOUR, close_time, MINUTE)]
                if any(c is None for c in window):
                    continue
                last = window[-1]
                points.append([close_time, float(last["c"]), sum(float(c["v"]) for c in window), float(last["l"]), float(last["h"])])
            rec["candle_backfill"] = {
                "source": "Hyperliquid candleSnapshot 1m",
                "symbol": coin,
                "columns": ["close_time_ms", "close", "volume_1h", "low", "high"],
                "points": points,
            }
    except Exception as e:
        errors["volume_1h"] = str(e)

    try:
        recent = retry(lambda: info.post("/info", {"type": "recentTrades", "coin": coin}))
        if not isinstance(recent, list):
            raise RuntimeError(f"Unexpected recentTrades response: {recent!r}")
        stream.add(recent)
    except Exception as e:
        errors["recent_trades"] = str(e)

    retained = stream.snapshot(coin, min(ts - HOUR, end - HOUR), ts)
    observed = [t for t in retained if ts - HOUR <= t["time"] <= ts]
    buys = [t for t in observed if t.get("side") == "B"]
    sells = [t for t in observed if t.get("side") == "A"]
    if observed or "recent_trades" not in errors:
        rec["buy_volume_1h"] = sum(float(t["sz"]) for t in buys)
        rec["sell_volume_1h"] = sum(float(t["sz"]) for t in sells)
        rec["buy_volume_usd"] = sum(float(t["sz"]) * float(t["px"]) for t in buys)
        rec["sell_volume_usd"] = sum(float(t["sz"]) * float(t["px"]) for t in sells)
    total = (rec["buy_volume_1h"] or 0) + (rec["sell_volume_1h"] or 0)
    rec["buyer_share"] = rec["buy_volume_1h"] / total if total > 0 else None
    times = [t["time"] for t in observed]
    coverage = (total / rec["volume_1h"]) if rec.get("volume_1h") else None

    # Compare identical completed-candle windows so the current partial minute
    # does not distort measured coverage.
    def measured(minutes):
        ws = end - minutes * MINUTE
        cs = [c for c in candles if ws <= c["t"] < end]
        tr = [t for t in retained if ws <= t["time"] < end]
        buy = sum(float(t["sz"]) for t in tr if t.get("side") == "B")
        sell = sum(float(t["sz"]) for t in tr if t.get("side") == "A")
        cv = sum(float(c["v"]) for c in cs)
        return {
            "minutes": minutes, "start_ms": ws, "end_ms": end,
            "buy_volume": buy, "sell_volume": sell, "trade_count": len(tr),
            "candle_count": len(cs), "candle_volume": cv,
            "coverage": (buy + sell) / cv if cv > 0 and len(cs) == minutes else None,
        }

    aligned = measured(60)
    recent_windows = [measured(30), measured(15)]
    aligned_cov = aligned["coverage"]
    sufficient = aligned_cov is not None and 0.50 <= aligned_cov <= 1.20
    with stream.lock:
        stream.coverage[coin] = aligned_cov
        recent_issues = [
            e for e in stream.events
            if e.get("event") != "connected" and (parse_ms(e.get("time")) or 0) >= ts - HOUR
        ]
    rec["taker_flow"] = {
        "quality_version": 2,
        "method": "Actual aggressor-side trades (B=buy, A=sell), deduplicated from persisted trades, public websocket, Info recentTrades, and public participant fills.",
        "trade_count": len(observed),
        "buy_trade_count": len(buys),
        "sell_trade_count": len(sells),
        "first_trade": iso(min(times)) if times else None,
        "last_trade": iso(max(times)) if times else None,
        "collection_started": iso(stream.started_ms),
        "window_end": iso(ts),
        "observed_to_candle_volume_ratio": coverage,
        "aligned_hour": aligned,
        "recent_windows": recent_windows,
        "full_hour": bool(aligned_cov is not None and 0.90 <= aligned_cov <= 1.20),
        "sufficient": bool(sufficient),
        "websocket_connected": stream.connected.is_set(),
        "recent_stream_issues": len(recent_issues),
        "note": "Completeness is measured from actual taker volume versus completed candles; brief reconnects do not permanently invalidate recovered data.",
    }
    if errors:
        rec["status"] = "partial"
        rec["errors"] = errors
    return rec

def atomic_json(path, obj):
    tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2)
        f.write("\n")
    os.replace(tmp, path)

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pulls", type=int, default=10, help="Number of pulls; 0 runs until stopped.")
    ap.add_argument("--interval", type=float, default=60)
    args = ap.parse_args()

    BASE.mkdir(parents=True, exist_ok=True)
    lockfile = open(BASE / "hl_poller.lock", "a+")
    try:
        fcntl.flock(lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit("Another hl_poller process is already running.")
    lockfile.seek(0)
    lockfile.truncate()
    lockfile.write(str(os.getpid()) + "\n")
    lockfile.flush()

    info = ReadOnlyInfo(websocket.MAINNET_API_URL, skip_ws=True, timeout=15)
    mapping, initial_cache, initial_errors = resolve(info)
    print(json.dumps({"mapping": mapping, "discovery_errors": initial_errors}), flush=True)
    stream = TradeStream(TRADE_CACHE)
    stream.start([m["symbol"] for m in mapping.values() if m["symbol"]])
    threading.Thread(target=stream.backfill_loop, args=(info,), daemon=True).start()

    def terminate(signum, frame):
        raise SystemExit(0)
    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGHUP, terminate)
    run_id = str(uuid.uuid4())
    used_dexes = sorted({m["dex_param"] for m in mapping.values() if m["symbol"]})
    next_start = time.time()
    pull = 0
    previous_ts = None
    previous_bad = False
    try:
        while args.pulls == 0 or pull < args.pulls:
            while True:
                delay = next_start - time.time()
                if delay <= 0:
                    break
                time.sleep(min(delay, 1.0))
            pull += 1
            started = time.time()
            ts = now_ms()
            include_backfill = (
                pull == 1 or previous_ts is None or ts - previous_ts > 90_000
                or ts <= previous_ts or previous_bad or pull % 10 == 0
            )
            if pull == 1:
                cache, ctx_errors = initial_cache, initial_errors
            else:
                cache, ctx_errors = {}, {}
                for dex in used_dexes:
                    try:
                        cache[dex] = index_ctx(fetch_ctx(info, dex))
                    except Exception as e:
                        ctx_errors[dex] = str(e)
            markets = {}
            for agent, alias in MARKETS:
                markets[alias] = pull_market(info, stream, mapping[alias], cache, ctx_errors, ts, include_backfill)

            if now_ms() - ts > 60_000:
                # The host may have paused during a pull. Discard mixed-time data
                # and immediately collect a fresh snapshot.
                print(f"Discarded pull started at {iso(ts)} because it took over 60 seconds", flush=True)
                pull -= 1
                previous_bad = True
                next_start = time.time()
                if pull == 0:
                    initial_cache, initial_errors = {}, {}
                    for dex in used_dexes:
                        try:
                            initial_cache[dex] = index_ctx(fetch_ctx(info, dex))
                        except Exception as e:
                            initial_errors[dex] = str(e)
                continue
            record = {
                "run_id": run_id,
                "pull": pull,
                "timestamp": iso(ts),
                "timestamp_ms": ts,
                "completed_at": iso(now_ms()),
                "source": "Hyperliquid mainnet public Info API",
                "read_only": True,
                "units": {
                    "mid_price": "quote currency per base unit",
                    "volume_1h": "base asset units",
                    "buy_volume_1h": "base asset units; observed trades only, see taker_flow",
                    "sell_volume_1h": "base asset units; observed trades only, see taker_flow",
                    "funding": "hourly funding rate as a decimal fraction",
                    "open_interest": "base asset units",
                },
                "symbol_mapping": {a: m["symbol"] for a, m in mapping.items()},
                "markets": markets,
                "stream_events": list(stream.events),
            }
            with open(FEED, "a") as f:
                fcntl.flock(f, fcntl.LOCK_EX)
                f.write(json.dumps(record, separators=(",", ":")) + "\n")
                f.flush()
                os.fsync(f.fileno())
                fcntl.flock(f, fcntl.LOCK_UN)
            atomic_json(LATEST, record)
            published = getattr(stream, "published_candles", None)
            if published is None:
                published = stream.published_candles = {}
            for market_data in markets.values():
                block = market_data.get("candles_1m")
                if isinstance(block, dict) and block.get("points") and not (market_data.get("errors") or {}).get("candles_1m"):
                    # Re-publish the latest completed minute and the forming minute next time.
                    published[block["symbol"]] = (ts // MINUTE) * MINUTE - MINUTE
                elif market_data.get("symbol") and market_data["symbol"] not in published:
                    published[market_data["symbol"]] = (ts // MINUTE) * MINUTE - HOUR
            try:
                stream.save()
            except Exception as e:
                print(f"Could not save trade cache: {e}", flush=True)
            stream.backfill_wake.set()
            bad = {a: m.get("errors") or m.get("reason") for a, m in markets.items() if m["status"] != "ok"}
            previous_ts = ts
            previous_bad = any(m.get("mid_price") is None for m in markets.values())
            print(f"Pull {pull} written at {record['timestamp']}; duration {time.time()-started:.1f}s; issues={json.dumps(bad)}", flush=True)
            next_start = started + args.interval
            if next_start < time.time():
                next_start = time.time()
    finally:
        stream.stop()

if __name__ == "__main__":
    main()
