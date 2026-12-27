import copy
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))
import paper_fund_engine as p
import fund_watchdog as wd
import test_paper_fund_engine as base

try:
    import hl_poller as poller
except ImportError:
    poller = None


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.f = base.PaperFundTests()
        self.f.setUp()
        self.e = self.f.e

    def tearDown(self):
        self.f.tearDown()

    def add_backfill(self, raw, market="BTC"):
        ts = raw["timestamp_ms"]
        end = ts // p.MINUTE * p.MINUTE
        points = []
        for i, t in enumerate(range(end - p.HOUR, end + p.MINUTE, p.MINUTE)):
            price = 100 * (1 + 0.0038 * i / 60)
            points.append([t, price, 100 + (i % 2) * 10, price - 0.01])
        raw["markets"][market]["candle_backfill"] = {
            "source": "Hyperliquid candleSnapshot 1m",
            "symbol": p.MARKETS[market][1],
            "points": points,
        }
        return raw

    def window(self, ts, minutes, coverage=0.9, buyers=0.8, count=30):
        end = ts // p.MINUTE * p.MINUTE
        total = 100 * coverage
        return {
            "minutes": minutes, "start_ms": end - minutes * p.MINUTE, "end_ms": end,
            "buy_volume": total * buyers, "sell_volume": total * (1 - buyers),
            "trade_count": count, "candle_count": minutes, "candle_volume": 100,
            "coverage": coverage,
        }

    def v2(self, raw, hourly=0.9, recent=0.1, market="BTC"):
        ts = raw["timestamp_ms"]
        d = raw["markets"][market]
        d["taker_flow"] = {
            "quality_version": 2, "full_hour": False, "websocket_connected": True,
            "window_end": p.iso(ts), "collection_started": p.iso(ts),
            "observed_to_candle_volume_ratio": hourly,
            "aligned_hour": self.window(ts, 60, hourly),
            "recent_windows": [self.window(ts, 30, recent), self.window(ts, 15, recent)],
        }
        raw["stream_events"] = [{"time": p.iso(ts - 1000), "event": "disconnected"}]
        return raw

    def process(self, raw):
        self.e.process(p.FeedTailer.compact(raw), allow_entries=False)

    def gap_record(self, minutes=30):
        return self.f.record(price=100.4, volume=200, buyers=0.8, minutes=minutes)

    def test_complete_candle_backfill_restores_watch_and_full_pipeline(self):
        self.f.warmup()
        raw = self.v2(self.add_backfill(self.gap_record()))
        self.process(raw)
        ts = self.e.current["timestamp_ms"]
        self.assertTrue(self.e.feed.watched("BTC", ts))
        self.assertFalse(self.e.feed.watched("ETH", ts))
        self.assertGreaterEqual(self.e.feed.backfill_info["BTC"]["candles"], 60)
        ticket = self.f.ticket()
        self.assertTrue(self.e.sniper.execute(ticket))
        self.assertEqual(
            self.e.state["open_positions"]["BTC"]["pipeline"],
            ["HUNTER", "GUARD", "JUDGE", "BANKER", "SNIPER", "SCRIBE"],
        )

    def test_backfill_does_not_bypass_initial_sixty_minute_watch(self):
        self.f.i = 0
        raw = self.add_backfill(self.f.record(price=100.4, volume=200, minutes=0))
        self.process(raw)
        self.assertEqual(self.e.feed.watch_minutes("BTC"), 0)
        raw = self.add_backfill(self.f.record(price=100.4, volume=200, minutes=10))
        self.process(raw)
        self.assertAlmostEqual(self.e.feed.watch_minutes("BTC"), 10)
        self.assertIsNone(self.e.scouts["HUNTER"].scan("BTC"))

    def test_incomplete_or_wrong_symbol_backfill_fails_closed(self):
        for kind in ("missing", "gap", "symbol", "future"):
            with self.subTest(kind=kind):
                self.f.tearDown()
                self.f.setUp()
                self.e = self.f.e
                self.f.warmup()
                raw = self.add_backfill(self.gap_record())
                bf = raw["markets"]["BTC"]["candle_backfill"]
                if kind == "missing":
                    del raw["markets"]["BTC"]["candle_backfill"]
                elif kind == "gap":
                    del bf["points"][20]
                elif kind == "symbol":
                    bf["symbol"] = "ETH"
                else:
                    bf["points"][-1][0] = raw["timestamp_ms"] + 1
                self.process(raw)
                self.assertEqual(self.e.feed.watch_minutes("BTC"), 0)
                self.assertIsNone(self.e.scouts["HUNTER"].scan("BTC"))

    def test_measured_hourly_flow_survives_brief_disconnect(self):
        self.f.warmup()
        self.process(self.v2(self.f.record(price=100.4, volume=200), hourly=0.84))
        idea = self.e.guard.review(self.f.idea())
        self.assertIsNotNone(idea)
        self.assertEqual(self.e.judge.debate(idea)[0], "PASS")

    def test_verified_recent_actual_flow_fallback(self):
        self.f.warmup()
        self.process(self.v2(self.f.record(price=100.4, volume=200), hourly=0.2, recent=0.9))
        met = p.metrics(self.e.feed, "BTC", self.e.current["timestamp_ms"])
        self.assertEqual(met["buyer_source"], "recent_30m")
        self.assertAlmostEqual(met["buyer_share"], 0.8)
        idea = self.e.guard.review(self.f.idea())
        self.assertIsNotNone(idea)
        self.assertEqual(self.e.judge.debate(idea)[0], "PASS")

    def test_insufficient_missing_or_stale_v2_flow_is_killed(self):
        self.f.warmup()
        raw = self.v2(self.f.record(price=100.4, volume=200), hourly=0.2, recent=0.2)
        self.process(raw)
        idea = self.e.guard.review(self.f.idea())
        self.assertIsNotNone(idea)
        self.assertEqual(self.e.judge.debate(idea)[0], "KILL")

        d = self.e.current["markets"]["BTC"]
        ts = self.e.current["timestamp_ms"]
        good = self.v2({"timestamp_ms": ts, "markets": {"BTC": copy.deepcopy(d)}})["markets"]["BTC"]
        self.assertIsNotNone(p.verified_flow(good, ts))
        stale = copy.deepcopy(good)
        stale["taker_flow"]["window_end"] = p.iso(ts - 5 * p.MINUTE)
        self.assertIsNone(p.verified_flow(stale, ts))
        bad = copy.deepcopy(good)
        bad["taker_flow"]["aligned_hour"]["coverage"] = 0.99
        self.assertIsNone(p.verified_flow(bad, ts))
        few = self.v2({"timestamp_ms": ts, "markets": {"BTC": copy.deepcopy(d)}}, hourly=0.1, recent=0.9)["markets"]["BTC"]
        for w in few["taker_flow"]["recent_windows"]:
            w["trade_count"] = 2
        self.assertIsNone(p.verified_flow(few, ts))

        self.e.current["markets"]["BTC"] = good
        self.e.replay = False
        with mock.patch.object(p, "wall_ms", return_value=ts + 10 * p.MINUTE):
            self.assertEqual(self.e.judge.debate(idea)[0], "KILL")

    def test_backfilled_candle_enforces_missed_stop(self):
        ticket = self.f.open()
        raw = self.add_backfill(self.gap_record(minutes=5))
        bf = raw["markets"]["BTC"]["candle_backfill"]
        bf["points"][-2][3] = ticket["stop_price"] - 0.1
        self.process(raw)
        self.assertNotIn("BTC", self.e.state["open_positions"])
        self.assertIn("during feed gap", self.e.state["closed_trades"][-1]["exit_reason"])
        self.assertIn("BTC", self.e.state["cooldowns"])

    def test_watchdog_parses_timezone_aware_timestamps(self):
        et = wd.parse_timestamp({"updated_at": "2026-12-27T08:29:00-05:00"}, "engine")
        utc = wd.parse_timestamp({"updated_at": "2026-12-27T13:29:00Z"}, "engine")
        self.assertEqual(et, utc)
        self.assertEqual(wd.parse_timestamp({"timestamp_ms": int(et * 1000)}, "poller"), et)
        with self.assertRaises(ValueError):
            wd.parse_timestamp({"updated_at": "2026-12-27T08:29:00"}, "engine")

    def test_watchdog_waits_for_recovery_and_restarts_only_failed_service(self):
        healthy = {"alive": True, "fresh": True, "healthy": True}
        stale = {"alive": True, "fresh": False, "healthy": False}
        dead = {"alive": False, "fresh": False, "healthy": False}

        calls = {"poller": 0, "engine": 0}
        def recovering(name):
            calls[name] += 1
            return stale if calls[name] == 1 else healthy

        with mock.patch.object(wd, "inspect", side_effect=recovering), \
             mock.patch.object(wd.time, "sleep"), \
             mock.patch.object(wd, "stop") as stop, \
             mock.patch.object(wd, "start") as start:
            result = wd.run(repair=True, grace=90)
            self.assertTrue(result["healthy"])
            stop.assert_not_called()
            start.assert_not_called()

        state = {"poller": healthy, "engine": dead}
        def start_service(name):
            state[name] = healthy
            return 123
        def start_with_data(name):
            pid = start_service(name)
            (Path(wd.BASE) / wd.SERVICES[name]["data"]).write_text(json.dumps({
                "timestamp_ms": int(time.time() * 1000) + 1,
                "updated_at": datetime_now(),
            }))
            return pid

        def datetime_now():
            return wd.datetime.now(wd.TZ).isoformat()

        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(wd, "BASE", Path(tmp)), \
             mock.patch.object(wd, "inspect", side_effect=lambda n: state[n]), \
             mock.patch.object(wd, "stop") as stop, \
             mock.patch.object(wd, "start", side_effect=start_with_data) as start:
            result = wd.run(repair=True, grace=0)
            start.assert_called_once_with("engine")
            stop.assert_not_called()
            self.assertTrue(result["healthy"])

    @unittest.skipIf(poller is None, "poller dependencies require the Hyperliquid virtual environment")
    def test_poller_persists_and_deduplicates_trades(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trades.gz"
            now = poller.now_ms()
            trade = {"coin": "BTC", "time": now - 1000, "tid": 1, "hash": "h",
                     "side": "B", "sz": "2", "px": "100"}
            old = dict(trade, time=now - 2 * poller.HOUR, tid=2)
            a = poller.TradeStream(path)
            a.trades = {"BTC": {}}
            a.add([trade, trade, old])
            a.save()
            b = poller.TradeStream(path)
            b.trades = {"BTC": {}}
            b.load()
            b.add([dict(trade, hash="different")])
            rows = b.snapshot("BTC", now - poller.HOUR, now)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["sz"], "2")

    @unittest.skipIf(poller is None, "poller dependencies require the Hyperliquid virtual environment")
    def test_poller_builds_backfill_and_measured_flow(self):
        now = poller.now_ms()
        end = now // poller.MINUTE * poller.MINUTE
        candles = [
            {"t": t, "o": "100", "h": "101", "l": "99", "c": "100", "v": "10", "n": 1}
            for t in range(end - 120 * poller.MINUTE, end, poller.MINUTE)
        ]
        trades = [
            {"coin": "BTC", "time": t + 1000, "tid": i, "hash": str(i),
             "side": "B", "sz": "10", "px": "100"}
            for i, t in enumerate(range(end - 60 * poller.MINUTE, end, poller.MINUTE))
        ]

        class Info:
            def post(self, path, payload):
                if payload["type"] == "candleSnapshot":
                    return candles
                if payload["type"] == "recentTrades":
                    return trades[-10:]
                raise AssertionError(payload)

        stream = poller.TradeStream()
        stream.trades = {"BTC": {}}
        stream.add(trades)
        stream.connected.set()
        stream.event("disconnected")
        ctx = {"BTC": ({"maxLeverage": 20}, {"midPx": "100", "funding": "0.00001", "openInterest": "1000"})}
        m = {"agent": "HUNTER", "alias": "BTC", "symbol": "BTC", "dex_param": "", "status": "ok"}
        rec = poller.pull_market(Info(), stream, m, {"": ctx}, {}, now, include_backfill=True)
        self.assertEqual(rec["status"], "ok")
        self.assertEqual(rec["volume_1h"], 600)
        self.assertEqual(len(rec["candle_backfill"]["points"]), 61)
        self.assertTrue(rec["taker_flow"]["full_hour"])
        self.assertAlmostEqual(rec["taker_flow"]["aligned_hour"]["coverage"], 1.0)
        self.assertIsNotNone(p.verified_flow(rec, now))


if __name__ == "__main__":
    unittest.main()
