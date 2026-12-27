import contextlib
import copy
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))
import paper_fund_engine as p
import test_paper_fund_engine as base

try:
    import hl_poller as poller
except ImportError:
    poller = None


class SafetyTests(unittest.TestCase):
    def setUp(self):
        self.f = base.PaperFundTests()
        self.f.setUp()
        self.e = self.f.e
        self.env = mock.patch.dict(os.environ, {}, clear=False)
        self.env.start()
        for k in list(os.environ):
            if k.startswith("HL_FUND_"):
                del os.environ[k]

    def tearDown(self):
        self.env.stop()
        self.f.tearDown()

    def configure(self, **risk):
        self.e.risk = p.validate_risk(risk)

    def candle_step(self, bars, price=100.4, mark=None, minutes=1, backfill=False, symbol="BTC"):
        raw = self.f.record(price=price, minutes=minutes)
        d = raw["markets"]["BTC"]
        if mark is not None:
            d["mark_price"] = mark
        if backfill:
            d["candle_backfill"] = {
                "source": "Hyperliquid candleSnapshot 1m", "symbol": symbol,
                "points": [[t + p.MINUTE, price, 100, low, high] for t, low, high in bars],
            }
        else:
            d["candles_1m"] = {
                "source": "Hyperliquid candleSnapshot 1m", "symbol": symbol,
                "points": [[t, price, high, low, price] for t, low, high in bars],
            }
        self.e.process(p.FeedTailer.compact(raw), allow_entries=False)
        return raw

    def next_bar(self, offset=1):
        return self.e.current["timestamp_ms"] + offset * p.MINUTE

    def assert_stopped(self, ticket):
        self.assertNotIn("BTC", self.e.state["open_positions"])
        stops = self.f.events("STOP_OUT")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["details"]["price"], ticket["stop_price"])
        self.assertEqual(self.e.state["closed_trades"][-1]["remaining_quantity"], 0)
        return stops[0]

    def test_intrabar_dip_recovered_before_poll_stops_at_fixed_price(self):
        t = self.f.open()
        self.candle_step([(self.next_bar(), t["stop_price"] - 0.2, t["entry_price"] + 0.1)])
        ev = self.assert_stopped(t)
        self.assertEqual(ev["details"]["trigger"]["source"], "candle_1m")

    def test_backfilled_gap_checks_every_candle_in_order(self):
        t = self.f.open()
        a, b, c = self.next_bar(1), self.next_bar(2), self.next_bar(3)
        tp = t["take_profit_tranches"][0]["price"]
        self.candle_step([
            (c, t["entry_price"], t["entry_price"]),
            (b, t["stop_price"] - 0.1, t["entry_price"]),
            (a, t["entry_price"], tp + 0.01),
        ], minutes=3, backfill=True)
        self.assertEqual(len(self.f.events("TAKE_PROFIT")), 1)
        ev = self.assert_stopped(t)
        self.assertEqual(ev["details"]["trigger"]["source"], "backfill")
        self.assertAlmostEqual(ev["details"]["quantity"], t["quantity"] * 0.60)

    def test_same_bar_stop_and_take_profit_is_stop_first(self):
        for backfill in (False, True):
            with self.subTest(backfill=backfill):
                self.f.tearDown()
                self.f.setUp()
                self.e = self.f.e
                t = self.f.open()
                self.candle_step([(self.next_bar(), t["stop_price"], t["take_profit_tranches"][-1]["price"] + 1)],
                                 minutes=2, backfill=backfill)
                ev = self.assert_stopped(t)
                self.assertTrue(ev["details"]["trigger"]["stop_and_take_profit_same_bar"])
                self.assertEqual(self.f.events("TAKE_PROFIT"), [])

    def test_intrabar_take_profits_fill_even_if_price_recovers(self):
        for backfill in (False, True):
            with self.subTest(backfill=backfill):
                self.f.tearDown()
                self.f.setUp()
                self.e = self.f.e
                t = self.f.open()
                first, second, third = t["take_profit_tranches"]
                self.candle_step([(self.next_bar(), t["entry_price"], second["price"])], minutes=2, backfill=backfill)
                exits = self.f.events("TAKE_PROFIT")
                self.assertEqual([x["details"]["tranche"] for x in exits], [1, 2])
                self.assertEqual([x["details"]["price"] for x in exits], [first["price"], second["price"]])
                self.assertEqual(self.e.state["open_positions"]["BTC"]["stop_price"], t["stop_price"])
                self.candle_step([(self.next_bar(), t["entry_price"], third["price"])], minutes=2, backfill=backfill)
                self.assertFalse(self.e.state["open_positions"])
                self.assertEqual(self.e.state["counters"]["wins"], 1)

    def test_partial_candle_updates_and_duplicate_candles(self):
        t = self.f.open()
        bar = self.next_bar()
        tp = t["take_profit_tranches"][0]["price"]
        self.candle_step([(bar, t["entry_price"], tp)])
        self.candle_step([(bar, t["entry_price"], tp)])
        self.assertEqual(len(self.f.events("TAKE_PROFIT")), 1)
        self.candle_step([(bar, t["stop_price"] - .01, tp)])
        self.assert_stopped(t)

    def test_current_partial_candle_is_monitored(self):
        t = self.f.open()
        raw = self.f.record(price=100.4)
        start = raw["timestamp_ms"]
        raw["timestamp_ms"] += 20000
        raw["markets"]["BTC"]["candles_1m"] = {
            "source": "Hyperliquid candleSnapshot 1m", "symbol": "BTC",
            "points": [[start, 100.4, 100.5, t["stop_price"] - .1, 100.4]],
        }
        self.e.process(p.FeedTailer.compact(raw), allow_entries=False)
        ev = self.assert_stopped(t)
        self.assertTrue(ev["details"]["trigger"]["partial"])

    def test_mark_price_triggers_stop_and_take_profit(self):
        t = self.f.open()
        tp = t["take_profit_tranches"][0]["price"]
        self.candle_step([], mark=tp)
        self.assertEqual(len(self.f.events("TAKE_PROFIT")), 1)
        self.candle_step([], mark=t["stop_price"] - .01)
        ev = self.assert_stopped(t)
        self.assertEqual(ev["details"]["trigger"]["field"], "mark_price")

    def test_missing_mid_still_monitors_candles(self):
        t = self.f.open()
        raw = self.f.record(price=100.4)
        d = raw["markets"]["BTC"]
        d["mid_price"] = None
        d["candles_1m"] = {
            "source": "Hyperliquid candleSnapshot 1m", "symbol": "BTC",
            "points": [[raw["timestamp_ms"], 100.4, 100.4, t["stop_price"], 100.4]],
        }
        self.e.process(p.FeedTailer.compact(raw), allow_entries=False)
        self.assert_stopped(t)

    def test_preentry_future_and_wrong_symbol_candles_are_ignored(self):
        t = self.f.open()
        opened = self.e.current["timestamp_ms"]
        self.candle_step([
            (opened - p.MINUTE, 1, 200),
            (opened + 5 * p.MINUTE, 1, 200),
        ])
        self.assertIn("BTC", self.e.state["open_positions"])
        self.candle_step([(self.next_bar(), 1, 200)], symbol="ETH")
        self.assertIn("BTC", self.e.state["open_positions"])
        self.assertEqual(self.f.events("TAKE_PROFIT"), [])
        self.assertEqual(self.e.state["open_positions"]["BTC"]["stop_price"], t["stop_price"])

    def test_entry_candle_stop_is_conservative(self):
        self.f.warmup()
        self.f.signal()
        # Move entry into the middle of a minute.
        raw = self.f.record(price=100.4, volume=200, buyers=.8)
        start = raw["timestamp_ms"]
        raw["timestamp_ms"] = start + 10000
        self.e.process(p.FeedTailer.compact(raw), allow_entries=False)
        t = self.f.ticket()
        self.assertTrue(self.e.sniper.execute(t))
        self.candle_step([(start, t["stop_price"] - .1, t["take_profit_tranches"][0]["price"])])
        self.assert_stopped(t)

    def test_candle_monitoring_survives_restart(self):
        t = self.f.open()
        self.e.persist = True
        with mock.patch.object(p.os, "fsync"):
            self.e.save()
            restored = p.Engine(self.f.feed, self.f.state, self.f.ledger, replay=True, persist=True)
            restored.current = copy.deepcopy(self.e.current)
            self.e = self.f.e = restored
            self.candle_step([(self.next_bar(), t["stop_price"] - .1, 100.5)])
            self.e.save()
        saved = json.loads(self.f.state.read_text())
        self.assertFalse(saved["open_positions"])
        self.assertEqual(saved["counters"]["losses"], 1)

    def test_missing_candle_is_recorded_and_late_backfill_closes(self):
        t = self.f.open()
        first = self.next_bar()
        self.candle_step([(self.next_bar(2), 100.4, 100.5)], minutes=2)
        self.assertTrue(self.f.events("MONITOR_GAP"))
        self.candle_step([(first, t["stop_price"], 100.5)], backfill=True)
        self.assert_stopped(t)

    @unittest.skipIf(poller is None, "poller dependencies require the Hyperliquid virtual environment")
    def test_poller_publishes_completed_and_current_ohlc(self):
        now = 1_798_350_000_000 + 20_000
        end = now // p.MINUTE * p.MINUTE
        candles = [
            {"t": t, "o": "100", "h": "102", "l": "98", "c": "101", "v": "10", "n": 1}
            for t in range(end - 180 * p.MINUTE, end + p.MINUTE, p.MINUTE)
        ]
        requests = []

        class Info:
            def post(self, path, payload):
                if payload["type"] == "candleSnapshot":
                    requests.append(payload["req"])
                    return candles
                if payload["type"] == "recentTrades":
                    return []
                raise AssertionError(payload)

        stream = poller.TradeStream()
        stream.trades = {"BTC": {}}
        ctx = {"BTC": ({"maxLeverage": 20}, {"midPx": "100", "markPx": "99.9", "funding": "0", "openInterest": "1000"})}
        m = {"agent": "HUNTER", "alias": "BTC", "symbol": "BTC", "dex_param": "", "status": "ok"}
        rec = poller.pull_market(Info(), stream, m, {"": ctx}, {}, now, include_backfill=True)
        points = rec["candles_1m"]["points"]
        self.assertEqual(points[-1], [end, 100.0, 102.0, 98.0, 101.0])
        self.assertEqual(requests[-1]["endTime"], now)
        self.assertEqual(rec["volume_1h"], 600)
        self.assertEqual(rec["mark_price"], 99.9)
        self.assertEqual(rec["candle_backfill"]["points"][-1][3:], [98.0, 102.0])

        stream.published_candles = {"BTC": end - 150 * p.MINUTE}
        rec = poller.pull_market(Info(), stream, m, {"": ctx}, {}, now, include_backfill=False)
        self.assertEqual(rec["candles_1m"]["points"][0][0], end - 150 * p.MINUTE)
        self.assertEqual(rec["volume_1h"], 600)

    @unittest.skipIf(poller is None, "poller dependencies require the Hyperliquid virtual environment")
    def test_poller_startup_fetches_candles_since_existing_position(self):
        now = 1_798_350_000_000 + 20_000
        end = now // p.MINUTE * p.MINUTE
        opened = end - 180 * p.MINUTE + 5000
        (self.f.dir / "paper_state.json").write_text(json.dumps({
            "open_positions": {"BTC": {"symbol": "BTC", "opened_ms": opened}}
        }))
        requests = []

        class Info:
            def post(self, path, payload):
                if payload["type"] == "candleSnapshot":
                    req = payload["req"]
                    requests.append(req)
                    return [{"t": t, "o": "100", "h": "101", "l": "99", "c": "100", "v": "1", "n": 1}
                            for t in range(req["startTime"], end + p.MINUTE, p.MINUTE)]
                if payload["type"] == "recentTrades":
                    return []
                raise AssertionError(payload)

        stream = poller.TradeStream()
        stream.trades = {"BTC": {}}
        ctx = {"BTC": ({"maxLeverage": 20}, {"midPx": "100", "markPx": "100", "funding": "0", "openInterest": "1000"})}
        m = {"agent": "HUNTER", "alias": "BTC", "symbol": "BTC", "dex_param": "", "status": "ok"}
        with mock.patch.object(poller, "BASE", self.f.dir):
            rec = poller.pull_market(Info(), stream, m, {"": ctx}, {}, now, include_backfill=True)
        self.assertEqual(requests[0]["startTime"], end - 180 * p.MINUTE)
        self.assertEqual(rec["candles_1m"]["points"][0][0], end - 180 * p.MINUTE)
        self.assertEqual(rec["volume_1h"], 60)

    def test_positive_gross_but_nonpositive_net_expectancy_is_killed(self):
        self.f.warmup()
        self.f.signal()
        for probability in (.38, .40, .42):
            with self.subTest(probability=probability):
                idea = self.f.forced_idea()
                with mock.patch.object(self.e.guard, "estimate", return_value=(probability, {})):
                    self.assertIsNone(self.e.guard.review(idea))
                kill = self.f.events("KILL")[-1]
                d = kill["details"]
                self.assertEqual(kill["stage"], "GUARD")
                self.assertEqual(d["kill_code"], "NONPOSITIVE_NET_EXPECTANCY")
                self.assertGreater(d["E_gross"], 0)
                self.assertLessEqual(d["E_net"], 0)
                c = d["costs"]
                self.assertAlmostEqual(c["entry_fee"], .00035)
                self.assertAlmostEqual(c["entry_slippage"], .0001)
                self.assertAlmostEqual(d["net_win"], d["win"] - c["win_round_trip_fees"] - c["win_round_trip_slippage"])
                self.assertAlmostEqual(d["net_loss"], d["loss"] + c["loss_round_trip_fees"] + c["loss_round_trip_slippage"])
                self.assertAlmostEqual(d["E_net"], probability * d["net_win"] - (1 - probability) * d["net_loss"])
        self.e.persist = True
        with mock.patch.object(p.os, "fsync"):
            self.e.save()
        saved = [json.loads(x) for x in self.f.ledger.read_text().splitlines()]
        self.assertTrue(any(x["event"] == "KILL" and "costs" in x.get("details", {}) for x in saved))

    def test_zero_net_expectancy_is_killed(self):
        self.f.warmup()
        self.f.signal()
        c = p.cost_breakdown(self.e.risk)
        win = p.WEIGHTED_WIN - c["win_total_cost"]
        loss = .003 + c["loss_total_cost"]
        probability = loss / (win + loss)
        with mock.patch.object(self.e.guard, "estimate", return_value=(probability, {})):
            real = p.net_expectancy
            def zero(prob, cfg):
                result = real(prob, cfg)
                result["E_net"] = 0.0
                return result
            with mock.patch.object(p, "net_expectancy", side_effect=zero):
                self.assertIsNone(self.e.guard.review(self.f.forced_idea()))
        self.assertEqual(self.f.events("KILL")[-1]["details"]["kill_code"], "NONPOSITIVE_NET_EXPECTANCY")

    def test_configurable_costs_change_guard_decision(self):
        self.f.warmup()
        self.f.signal()
        with mock.patch.object(self.e.guard, "estimate", return_value=(.38, {})):
            self.configure(taker_fee_bps=0, slippage_bps=0)
            self.assertIsNotNone(self.e.guard.review(self.f.forced_idea()))
            self.configure(taker_fee_bps=3.5, slippage_bps=1)
            self.assertIsNone(self.e.guard.review(self.f.forced_idea()))
        with mock.patch.object(self.e.guard, "estimate", return_value=(.55, {})):
            self.configure(slippage_bps=30)
            self.assertIsNone(self.e.guard.review(self.f.forced_idea()))
            self.configure(taker_fee_bps=30, slippage_bps=0)
            self.assertIsNone(self.e.guard.review(self.f.forced_idea()))

    def test_execution_rechecks_net_expectancy(self):
        self.f.warmup()
        self.f.signal()
        ticket = self.f.ticket()
        ticket["probability"] = .1
        ticket.pop("signature")
        ticket["signature"] = self.e.sign(ticket)
        self.e.issued[ticket["ticket_id"]] = copy.deepcopy(ticket)
        self.assertFalse(self.e.sniper.execute(ticket))
        self.assertFalse(self.e.state["open_positions"])

    def test_default_and_combined_risk_limits(self):
        self.f.warmup()
        self.f.signal()
        cases = [
            ({}, 10000),
            ({"max_leverage": 3}, 3000),
            ({"max_risk_pct": 1}, 1000 * .01 / .003),
            ({"max_leverage": 5, "max_risk_pct": .3}, 1000),
            ({"max_leverage": 2, "max_risk_dollars": 100, "max_risk_pct": 3}, 2000),
            ({"stop_pct": .006}, 5000),
        ]
        for cfg, expected in cases:
            with self.subTest(cfg=cfg):
                self.configure(**cfg)
                with mock.patch.object(self.e.guard, "estimate", return_value=(.9, {})):
                    t = self.f.ticket()
                self.assertAlmostEqual(t["notional_size"], expected)
                self.assertLessEqual(t["leverage"], 10)
        self.configure(max_risk_dollars=12, max_risk_pct=2, max_leverage=8)
        t = self.f.ticket()
        loss = t["quantity"] * (t["entry_price"] - t["stop_price"])
        fees = t["notional_size"] * .00035 + t["quantity"] * t["stop_price"] * .00035
        slip = t["notional_size"] * .0001 + t["quantity"] * t["stop_price"] * .0001
        self.assertLessEqual(loss + fees + slip, 12 + 1e-8)
        self.assertAlmostEqual(loss + fees + slip, 12)
        self.assertTrue(self.e.sniper.execute(t))

    def test_custom_stop_is_fixed_for_new_and_existing_positions(self):
        self.configure(stop_pct=.002)
        t = self.f.open()
        self.assertAlmostEqual(t["stop_price"], t["entry_price"] * .998)
        self.configure(stop_pct=.01)
        self.assertFalse(self.e.sniper.move_stop("BTC", t["entry_price"] * .99))
        self.assertEqual(self.e.state["open_positions"]["BTC"]["stop_price"], t["stop_price"])
        self.candle_step([(self.next_bar(), t["stop_price"], 100.4)])
        self.assert_stopped(t)

    def test_zero_effective_size_is_refused(self):
        self.f.warmup()
        self.f.signal()
        self.configure(max_risk_pct=0)
        judged = self.e.judge.review(self.e.guard.review(self.f.forced_idea()))
        self.assertIsNotNone(judged)
        self.assertIsNone(self.e.banker.write_ticket(judged))
        self.assertEqual(self.f.events("KILL")[-1]["stage"], "BANKER")
        self.assertIn("size", self.f.events("KILL")[-1]["reason"])

        self.configure()
        t = self.f.ticket()
        for size in (0, -1):
            bad = copy.deepcopy(t)
            bad["notional_size"] = size
            bad.pop("signature")
            bad["signature"] = self.e.sign(bad)
            self.e.issued[bad["ticket_id"]] = copy.deepcopy(bad)
            self.assertFalse(self.e.sniper.execute(bad))
        self.assertFalse(self.e.state["open_positions"])

    def test_sniper_rejects_ticket_after_limits_change(self):
        self.f.warmup()
        self.f.signal()
        t = self.f.ticket()
        self.configure(max_leverage=2)
        self.assertFalse(self.e.sniper.execute(t))
        self.assertFalse(self.e.state["open_positions"])

    def test_invalid_risk_configuration_rejected(self):
        bad = [
            {"max_leverage": 10.01}, {"max_leverage": 40}, {"max_leverage": 0},
            {"max_leverage": -1}, {"max_leverage": float("nan")},
            {"max_leverage": float("inf")}, {"max_leverage": True},
            {"max_risk_dollars": -1}, {"max_risk_pct": -1}, {"max_risk_pct": 101},
            {"stop_pct": 0}, {"stop_pct": 1}, {"stop_pct": -.003},
            {"taker_fee_bps": -1}, {"slippage_bps": -1}, {"unknown": 1},
        ]
        for cfg in bad:
            with self.subTest(cfg=cfg), self.assertRaises(ValueError):
                p.validate_risk(cfg)

    def test_json_environment_and_cli_precedence(self):
        cfgfile = self.f.dir / "risk.json"
        cfgfile.write_text(json.dumps({"max_leverage": 8, "max_risk_dollars": 20, "max_risk_pct": 2}))
        env = {"HL_FUND_MAX_LEVERAGE": "6", "HL_FUND_MAX_RISK_DOLLARS": "15"}
        cfg = p.load_risk_config(cfgfile, {"max_leverage": 4}, environ=env)
        self.assertEqual(cfg["max_leverage"], 4)
        self.assertEqual(cfg["max_risk_dollars"], 15)
        self.assertEqual(cfg["max_risk_pct"], 2)
        with self.assertRaises(FileNotFoundError):
            p.load_risk_config(self.f.dir / "missing.json", environ={})
        cfgfile.write_text(json.dumps({"mode": "LIVE"}))
        with self.assertRaises(PermissionError):
            p.load_risk_config(cfgfile, environ={})

        self.f.i = 0
        for j in range(60):
            self.f.append(self.f.record(price=100 * (1 + .004 * j / 60),
                                        volume=100 + (j % 2) * 10, minutes=0 if j == 0 else 1))
        self.f.append(self.f.record(price=100.4, volume=200))
        cfgfile.write_text(json.dumps({"max_leverage": 8}))
        args = ["--replay", "--feed", str(self.f.feed), "--config", str(cfgfile),
                "--max-leverage", "2", "--max-risk-dollars", "8", "--max-risk-pct", "1.5",
                "--stop-pct", ".0025", "--taker-fee-bps", "2", "--slippage-bps", ".5"]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(p.main(args), 0)
        report = json.loads(out.getvalue())
        self.assertEqual(report["risk_config"], {
            "max_leverage": 2, "max_risk_dollars": 8, "max_risk_pct": 1.5,
            "stop_pct": .0025, "taker_fee_bps": 2, "slippage_bps": .5,
        })
        self.assertEqual(report["trades"], 1)
        self.assertLessEqual(report["open_position_details"][0]["leverage"], 2)

    def test_cli_rejects_excess_leverage_and_live_modes(self):
        script = str(ROOT / "paper_fund_engine.py")
        commands = [
            ["--max-leverage", "10.1"],
            ["--max-leverage", "40", "--replay"],
            ["--mode", "LIVE"],
            ["--mode", "LIVE", "--replay"],
            ["--mode", "live"],
        ]
        for args in commands:
            with self.subTest(args=args):
                result = subprocess.run(
                    [sys.executable, script, *args, "--feed", str(self.f.feed),
                     "--state", str(self.f.state), "--ledger", str(self.f.ledger)],
                    capture_output=True, text=True, env=dict(os.environ))
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.f.state.exists())
                self.assertFalse(self.f.ledger.exists())
        with mock.patch.object(p, "wall_ms", return_value=p.parse_ms("2028-01-01T00:00:00+00:00")):
            with self.assertRaises(PermissionError):
                p.assert_paper("LIVE")
        self.assertTrue(p.PAPER_ONLY)

    def test_isolated_replay_with_external_candles(self):
        self.f.i = 0
        for j in range(60):
            self.f.append(self.f.record(price=100 * (1 + .004 * j / 60),
                                        volume=100 + (j % 2) * 10, minutes=0 if j == 0 else 1))
        signal = self.f.record(price=100.4, volume=200)
        self.f.append(signal)
        following = self.f.record(price=100.4)
        self.f.append(following)
        candle_file = self.f.dir / "candles.json"
        candle_file.write_text(json.dumps({
            "source": "Hyperliquid candleSnapshot 1m",
            "markets": {"BTC": {"symbol": "BTC", "candles": [
                {"t": signal["timestamp_ms"], "o": 100.4, "h": 100.5, "l": 99.0, "c": 100.4}
            ]}},
        }))
        self.f.state.write_text("live state sentinel")
        self.f.ledger.write_text("live ledger sentinel")
        report_file = self.f.dir / "report.json"
        args = ["--replay", "--feed", str(self.f.feed), "--state", str(self.f.state),
                "--ledger", str(self.f.ledger), "--candles", str(candle_file)]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(p.main(args + ["--report", str(report_file)]), 0)
        report = json.loads(report_file.read_text())
        self.assertEqual(report["cycles"], 62)
        self.assertEqual(report["trades"], 1)
        self.assertEqual(report["intrabar_stops"], 1)
        self.assertEqual(report["losses"], 1)
        self.assertEqual(report["rule_violations"], 0)
        self.assertEqual(self.f.state.read_text(), "live state sentinel")
        self.assertEqual(self.f.ledger.read_text(), "live ledger sentinel")
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            p.main(args + ["--report", str(self.f.state)])


if __name__ == "__main__":
    unittest.main()
