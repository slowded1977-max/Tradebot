import ast
import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import paper_fund_engine as p


class PaperFundTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.feed = self.dir / "feed.jsonl"
        self.state = self.dir / "state.json"
        self.ledger = self.dir / "ledger.jsonl"
        self.t0 = 1_798_350_000_000
        self.i = -1
        self.e = self.engine()

    def tearDown(self):
        self.tmp.cleanup()

    def engine(self, persist=False, balance=1000.0):
        return p.Engine(self.feed, self.state, self.ledger, starting_balance=balance,
                        replay=True, persist=persist)

    def record(self, market="BTC", price=100.0, volume=100.0, buyers=0.8, minutes=1):
        self.i += minutes
        ts = self.t0 + self.i * p.MINUTE
        markets = {}
        for m, (agent, symbol) in p.MARKETS.items():
            markets[m] = {
                "agent": agent, "symbol": symbol, "status": "ok",
                "mid_price": 100.0, "volume_1h": 100.0,
                "buy_volume_1h": 50.0, "sell_volume_1h": 50.0,
                "funding": 0.0000125, "open_interest": 1000.0, "max_leverage": 20,
                "taker_flow": {
                    "full_hour": True, "observed_to_candle_volume_ratio": 0.9,
                    "collection_started": p.iso(self.t0 - p.HOUR),
                    "websocket_connected": True,
                },
            }
        d = markets[market]
        d.update(mid_price=price, volume_1h=volume,
                 buy_volume_1h=100.0 * buyers, sell_volume_1h=100.0 * (1.0 - buyers))
        return {"timestamp_ms": ts, "timestamp": p.iso(ts), "read_only": True,
                "markets": markets, "stream_events": []}

    def compact(self, raw):
        return p.FeedTailer.compact(raw)

    def advance(self, price=100.0, market="BTC", volume=100.0, buyers=0.8, minutes=1):
        raw = self.record(market, price, volume, buyers, minutes)
        self.e.process(self.compact(raw), allow_entries=False)
        return self.e.current

    def warmup(self, minutes=59, market="BTC"):
        self.i = 0
        for j in range(minutes + 1):
            self.advance(price=100.0 * (1 + 0.004 * j / 60),
                         market=market, volume=100.0 + (j % 2) * 10, minutes=0 if j == 0 else 1)

    def signal(self, market="BTC", price=100.4):
        self.advance(price=price, market=market, volume=200.0, buyers=0.8)

    def idea(self, market="BTC"):
        idea = self.e.scouts[p.MARKETS[market][0]].scan(market)
        self.assertIsNotNone(idea, self.e.state["markets"].get(market))
        return idea

    def ticket(self, market="BTC"):
        idea = self.idea(market)
        guarded = self.e.guard.review(idea)
        self.assertIsNotNone(guarded, self.events()[-1:])
        judged = self.e.judge.review(guarded)
        self.assertIsNotNone(judged, self.events()[-1:])
        ticket = self.e.banker.write_ticket(judged)
        self.assertIsNotNone(ticket, self.events()[-1:])
        return ticket

    def open(self, market="BTC"):
        self.warmup(market=market)
        self.signal(market=market)
        t = self.ticket(market)
        self.assertTrue(self.e.sniper.execute(t))
        return t

    def events(self, event=None):
        ev = self.e.state["pending_events"]
        return [x for x in ev if event is None or x["event"] == event]

    def account(self):
        s = self.e.state
        return copy.deepcopy({k: s[k] for k in (
            "cash", "open_positions", "closed_trades", "fees_paid", "gross_realized_pnl", "cooldowns")})

    def forced_idea(self, market="BTC", score=0.85):
        """Create a scout idea at a controlled score using the current snapshot."""
        real = p.metrics(self.e.feed, market, self.e.current["timestamp_ms"])
        self.assertIsNotNone(real)
        data = copy.deepcopy(real)
        price = self.e.current["markets"][market]["mid_price"]
        data.update({
            "S": score, "price": price, "buyer_share": 0.8, "buyer_source": "hourly",
            "return_60m": 0.004, "return_15m": 0.001, "mean_price": price * 0.999,
            "efficiency": 0.9, "oi_change": 0.01,
            "components": {"vol_z": 2.0, "vol_z_norm": 0.88, "buyer_share": 0.8, "trend_norm": 1.0},
        })
        with mock.patch.object(p, "metrics", return_value=data):
            return self.e.scouts[p.MARKETS[market][0]].scan(market)

    def test_initial_account_and_configurable_balance(self):
        self.assertEqual(self.e.state["equity"], 1000.0)
        self.assertEqual(self.e.state["cash"], 1000.0)
        self.assertEqual(self.engine(balance=2500).state["equity"], 2500.0)
        for bad in (0, -1, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                self.engine(balance=bad)

    def test_full_pipeline_opens_paper_trade(self):
        self.warmup()
        raw = self.record(price=100.4, volume=200, buyers=0.8)
        self.e.process(self.compact(raw))
        self.assertIn("BTC", self.e.state["open_positions"])
        pos = self.e.state["open_positions"]["BTC"]
        self.assertEqual(pos["pipeline"], ["HUNTER", "GUARD", "JUDGE", "BANKER", "SNIPER", "SCRIBE"])
        self.assertEqual(pos["side"], "LONG")
        self.assertEqual(pos["leverage"], 10.0)
        self.assertAlmostEqual(pos["notional_size"], 10000.0)
        self.assertAlmostEqual(pos["stop_price"], 100.4 * 0.997)
        self.assertAlmostEqual(self.e.state["fees_paid"], 3.5)
        self.assertAlmostEqual(self.e.equity(), 995.5)
        self.assertAlmostEqual(self.e.state["slippage_paid"], 1.0)
        stages = [x["stage"] for x in self.events() if x["event"] in
                  ("IDEA", "PASS", "TICKET", "OPEN", "TRADE_RECORDED")]
        self.assertEqual(stages, ["HUNTER", "GUARD", "JUDGE", "BANKER", "SNIPER", "SCRIBE"])

    def test_all_nine_markets_route_to_correct_scouts(self):
        self.assertEqual(len(p.MARKETS), 9)
        for m, (agent, _) in p.MARKETS.items():
            with self.subTest(market=m):
                self.e = self.engine()
                self.i = -1
                t = self.open(m)
                self.assertEqual(t["scout"], agent)
                self.assertEqual(t["symbol"], p.MARKETS[m][1])

    def test_rule1_never_add_to_losing_trade(self):
        self.warmup()
        self.signal()
        spare = self.ticket()
        self.assertTrue(self.e.sniper.execute(self.ticket()))
        entry = self.e.state["open_positions"]["BTC"]["entry_price"]
        self.advance(price=entry * 0.999)
        before = self.account()
        self.assertFalse(self.e.sniper.add_to_position("BTC", 1))
        self.assertIn("Rule #1", self.events("BOSS_ALERT")[-1]["reason"])
        idea = self.forced_idea()
        self.assertIsNone(self.e.guard.review(idea))
        self.assertIn("Rule #1", self.events("KILL")[-1]["reason"])
        self.assertFalse(self.e.sniper.execute(spare))
        self.assertEqual(before, self.account())

    def test_rule2_stop_is_immutable_and_closes_at_threshold(self):
        t = self.open()
        stop = t["stop_price"]
        self.assertFalse(self.e.sniper.move_stop("BTC", stop * 0.99))
        self.assertFalse(self.e.sniper.move_stop("BTC", t["entry_price"]))
        self.assertEqual(self.e.state["open_positions"]["BTC"]["stop_price"], stop)
        self.advance(price=stop + 0.0001)
        self.assertIn("BTC", self.e.state["open_positions"])
        self.advance(price=stop)
        self.assertNotIn("BTC", self.e.state["open_positions"])
        closed = self.e.state["closed_trades"][-1]
        self.assertEqual(closed["remaining_quantity"], 0)
        self.assertEqual(self.e.state["counters"]["losses"], 1)
        self.assertAlmostEqual(closed["gross_pnl"], -30.0)
        self.assertLess(closed["net_pnl"], closed["gross_pnl"])
        self.assertEqual(len(self.events("STOP_OUT")), 1)
        self.assertIn("Stop hit", self.e.state["biggest_loss"]["reason"])

    def test_rule2_gap_below_stop_closes_at_fixed_stop(self):
        t = self.open()
        price = t["entry_price"] * 0.99
        self.advance(price=price)
        details = self.events("STOP_OUT")[-1]["details"]
        self.assertEqual(details["price"], t["stop_price"])
        self.assertEqual(details["trigger"]["mid_price"], price)

    def test_rule2_tampered_position_stop_uses_original(self):
        t = self.open()
        self.e.state["open_positions"]["BTC"]["stop_price"] = t["entry_price"] * 0.9
        self.advance(price=t["stop_price"])
        self.assertFalse(self.e.state["open_positions"])
        self.assertTrue(any("Rule #2" in x["reason"] for x in self.events("BOSS_ALERT")))

    def test_rule3_no_duplicate_market_position(self):
        self.warmup()
        self.signal()
        first, second = self.ticket(), self.ticket()
        self.assertTrue(self.e.sniper.execute(first))
        before = self.account()
        self.assertFalse(self.e.sniper.execute(second))
        self.assertIn("Rule #3", self.events("BOSS_ALERT")[-1]["reason"])
        self.advance(price=first["entry_price"] * 1.001)
        idea = self.forced_idea()
        self.assertIsNone(self.e.guard.review(idea))
        self.assertIn("Rule #3", self.events("KILL")[-1]["reason"])
        self.assertEqual(len(self.e.state["open_positions"]), 1)
        self.assertEqual(self.e.state["open_positions"]["BTC"]["quantity"],
                         before["open_positions"]["BTC"]["quantity"])

    def test_whole_balance_allows_only_one_position(self):
        self.open()
        idea = self.forced_idea("ETH")
        self.assertIsNone(self.e.guard.review(idea))
        self.assertIn("Capital limit", self.events("KILL")[-1]["reason"])

    def test_rule4_requires_sixty_continuous_minutes(self):
        self.warmup(minutes=58)
        self.signal()
        self.assertEqual(self.e.feed.watch_minutes("BTC"), 59)
        self.assertIsNone(self.e.scouts["HUNTER"].scan("BTC"))
        self.assertEqual(self.e.state["counters"]["total_ideas"], 0)
        self.signal()
        self.assertEqual(self.e.feed.watch_minutes("BTC"), 60)
        self.assertIsNotNone(self.e.scouts["HUNTER"].scan("BTC"))

    def test_rule4_gap_resets_watch_and_guard_rechecks(self):
        self.warmup()
        self.signal()
        idea = self.idea()
        self.e.feed.watch_start["BTC"] = self.e.current["timestamp_ms"] - 59 * p.MINUTE
        self.assertIsNone(self.e.guard.review(idea))
        self.assertIn("Rule #4", self.events("KILL")[-1]["reason"])
        self.advance(price=100.4, minutes=3)
        self.assertEqual(self.e.feed.watch_minutes("BTC"), 0)
        self.assertIsNone(self.e.scouts["HUNTER"].scan("BTC"))

    def test_rule5_scout_cannot_approve_size_or_execute(self):
        self.warmup()
        self.signal()
        scout = self.e.scouts["HUNTER"]
        for action in (scout.approve, scout.size, scout.execute):
            with self.assertRaises(p.PipelineError):
                action()
        idea = self.idea()
        with self.assertRaises(p.PipelineError):
            self.e.guard.review(copy.deepcopy(idea), actor="HUNTER")
        with self.assertRaises(p.PipelineError):
            self.e.judge.review(copy.deepcopy(idea), actor="HUNTER")
        with self.assertRaises(p.PipelineError):
            self.e.banker.write_ticket(copy.deepcopy(idea), actor="HUNTER")
        t = self.ticket()
        before = self.account()
        self.assertFalse(self.e.sniper.execute(t, actor="HUNTER"))
        self.assertEqual(before, self.account())
        with self.assertRaises(p.PipelineError):
            scout.scan("GOLD")

    def test_rule5_pipeline_cannot_skip_stages(self):
        self.warmup()
        self.signal()
        idea = self.idea()
        with self.assertRaises(p.PipelineError):
            self.e.judge.review(copy.deepcopy(idea))
        with self.assertRaises(p.PipelineError):
            self.e.banker.write_ticket(copy.deepcopy(idea))
        self.assertFalse(self.e.sniper.execute(copy.deepcopy(idea)))
        forged = copy.deepcopy(idea)
        forged["pipeline"] = ["HUNTER", "GUARD", "JUDGE"]
        with self.assertRaises(p.PipelineError):
            self.e.banker.write_ticket(forged)
        guarded = self.e.guard.review(copy.deepcopy(idea))
        with self.assertRaises(p.PipelineError):
            self.e.banker.write_ticket(guarded)
        self.assertFalse(self.e.state["open_positions"])

    def test_rule6_cooldown_after_loss(self):
        t = self.open()
        self.advance(price=t["stop_price"])
        loss_time = self.e.current["timestamp_ms"]
        self.assertEqual(self.e.state["cooldowns"]["BTC"], loss_time + 30 * p.MINUTE)
        self.advance(price=t["stop_price"])
        self.assertIsNone(self.e.guard.review(self.forced_idea()))
        self.assertIn("Rule #6", self.events("KILL")[-1]["reason"])

        # Other markets are not subject to this market's cooldown.
        other = self.forced_idea("ETH")
        self.assertIsNotNone(self.e.guard.review(other))

        for _ in range(28):
            self.advance(price=t["stop_price"])
        self.assertEqual(self.e.current["timestamp_ms"], loss_time + 29 * p.MINUTE)
        self.assertIsNone(self.e.guard.review(self.forced_idea()))
        self.advance(price=t["stop_price"])
        guarded = self.e.guard.review(self.forced_idea())
        self.assertIsNotNone(guarded)
        judged = self.e.judge.review(guarded)
        self.assertIsNotNone(judged)
        new = self.e.banker.write_ticket(judged)
        self.assertLess(new["notional_size"], t["notional_size"])
        self.assertLessEqual(new["leverage"], t["leverage"])
        self.assertTrue(self.e.sniper.execute(new))

    def test_rule6_blocks_revenge_and_oversized_ticket(self):
        t = self.open()
        self.advance(price=t["stop_price"])
        revenge = self.forced_idea("ETH")
        revenge["revenge"] = True
        self.e.seal(revenge)
        self.assertIsNone(self.e.guard.review(revenge))
        self.assertIn("Rule #6", self.events("KILL")[-1]["reason"])

        ticket = self.e.banker.write_ticket(self.e.judge.review(self.e.guard.review(self.forced_idea("ETH"))))
        boosted = copy.deepcopy(ticket)
        boosted["leverage"] = 11.0
        boosted["notional_size"] = boosted["balance"] * 11
        boosted.pop("signature")
        boosted["signature"] = self.e.sign(boosted)
        self.e.issued[boosted["ticket_id"]] = copy.deepcopy(boosted)
        before = self.account()
        self.assertFalse(self.e.sniper.execute(boosted))
        self.assertEqual(before, self.account())

    def test_signal_thresholds(self):
        self.warmup()
        self.signal()
        cases = [
            (0.0, "DROP"), (0.3999, "DROP"), (0.40, "WAIT"),
            (0.55, "WAIT"), (0.70, "WAIT"), (0.7001, "FORWARD"), (1.0, "FORWARD"),
        ]
        for score, expected in cases:
            with self.subTest(score=score):
                self.assertEqual(p.classify(score), expected)
                idea = self.forced_idea(score=score)
                self.assertEqual(idea is not None, expected == "FORWARD")
                self.assertEqual(self.e.state["markets"]["BTC"]["status"], expected)
        self.assertEqual(len(self.events("DROP")), 2)

    def test_score_is_bounded_and_missing_flow_waits(self):
        self.warmup()
        self.signal()
        ts = self.e.current["timestamp_ms"]
        met = p.metrics(self.e.feed, "BTC", ts)
        c = met["components"]
        self.assertAlmostEqual(met["S"], (c["vol_z_norm"] + c["buyer_share"] + c["trend_norm"]) / 3)
        self.assertGreaterEqual(met["S"], 0)
        self.assertLessEqual(met["S"], 1)
        d = self.e.current["markets"]["BTC"]
        d["buy_volume_1h"] = None
        d["sell_volume_1h"] = None
        d["buy_volume_recent"] = 3
        d["sell_volume_recent"] = 1
        self.assertEqual(p.buyer_flow(d), (0.75, "recent"))
        d["buy_volume_recent"] = None
        d["sell_volume_recent"] = None
        self.assertIsNone(self.e.scouts["HUNTER"].scan("BTC"))
        self.assertEqual(self.e.state["markets"]["BTC"]["status"], "MISSING_DATA")

    def test_guard_kills_nonpositive_expectancy(self):
        self.warmup()
        self.signal()
        breakeven = p.STOP_PCT / (p.WEIGHTED_WIN + p.STOP_PCT)
        for probability, ev in ((0.2, None), (breakeven, 0.0)):
            with self.subTest(probability=probability):
                idea = self.idea()
                with mock.patch.object(self.e.guard, "estimate", return_value=(probability, {})):
                    if ev == 0.0:
                        with mock.patch.object(p, "expectancy", return_value=0.0):
                            result = self.e.guard.review(idea)
                    else:
                        result = self.e.guard.review(idea)
                self.assertIsNone(result)
                kill = self.events("KILL")[-1]
                self.assertEqual(kill["stage"], "GUARD")
                for k in ("E", "p", "win", "loss"):
                    self.assertIn(k, kill["details"])
                self.assertLessEqual(kill["details"]["E"], 0)
                with self.assertRaises(p.PipelineError):
                    self.e.judge.review(idea)

    def test_guard_uses_historical_losses(self):
        self.warmup()
        self.signal()
        self.e.state["closed_trades"] = [
            {"market": "BTC", "net_pnl": -1.0, "leverage": 10.0} for _ in range(20)
        ]
        self.assertIsNone(self.e.guard.review(self.idea()))
        self.assertLess(self.events("KILL")[-1]["details"]["E"], 0)

    def test_judge_kills_ties_missing_and_partial_data(self):
        self.warmup()
        self.signal()

        def judge_with(change):
            saved = copy.deepcopy(self.e.current)
            try:
                idea = self.e.guard.review(self.idea())
                self.assertIsNotNone(idea)
                change(idea)
                self.e.seal(idea)
                return self.e.judge.review(idea)
            finally:
                self.e.current = saved

        def tie(idea):
            idea["metrics"]["components"]["vol_z"] = -1
            idea["metrics"]["components"]["buyer_share"] = 0.52
            idea["metrics"]["efficiency"] = 0.1
            self.e.current["markets"]["BTC"]["funding"] = 0.0001

        self.assertIsNone(judge_with(tie))
        self.assertIn("tied", self.events("KILL")[-1]["reason"])

        changes = [
            lambda i: self.e.current["markets"]["BTC"].pop("funding"),
            lambda i: self.e.current["markets"]["BTC"].update(status="partial"),
            lambda i: self.e.current["markets"]["BTC"].pop("taker_flow"),
            lambda i: self.e.current["markets"]["BTC"]["taker_flow"].update(full_hour=False),
        ]
        for change in changes:
            self.assertIsNone(judge_with(change))
            self.assertEqual(self.events("KILL")[-1]["stage"], "JUDGE")
            self.assertNotIn("\n", self.events("KILL")[-1]["reason"])
        self.assertFalse(self.e.state["open_positions"])

    def test_judge_handles_sticky_poller_disconnect_flag(self):
        self.warmup()
        self.signal()
        ts = self.e.current["timestamp_ms"]
        flow = self.e.current["markets"]["BTC"]["taker_flow"]
        flow["full_hour"] = False
        self.e.current["stream_issues"] = [{"time_ms": ts - 10 * p.MINUTE, "event": "disconnected"}]
        idea = self.e.guard.review(self.idea())
        self.assertEqual(self.e.judge.debate(idea)[0], "KILL")
        self.e.current["stream_issues"] = [{"time_ms": ts - 61 * p.MINUTE, "event": "disconnected"}]
        self.assertEqual(self.e.judge.debate(idea)[0], "PASS")
        flow["websocket_connected"] = False
        self.assertEqual(self.e.judge.debate(idea)[0], "KILL")

    def test_sniper_mismatch_does_nothing_and_alerts(self):
        self.warmup()
        self.signal()
        ticket = self.ticket()
        mutations = {
            "market": "ETH", "side": "SHORT", "notional_size": 20000,
            "stop_price": 1, "issuer": "HUNTER", "mode": "LIVE",
            "quantity": 1, "entry_price": 1, "leverage": 20,
            "pipeline": ["HUNTER", "BANKER"],
        }
        before = self.account()
        for key, value in mutations.items():
            with self.subTest(field=key):
                bad = copy.deepcopy(ticket)
                bad[key] = value
                count = len(self.events("BOSS_ALERT"))
                self.assertFalse(self.e.sniper.execute(bad))
                self.assertEqual(len(self.events("BOSS_ALERT")), count + 1)
                self.assertEqual(self.events("BOSS_ALERT")[-1]["result"], "NO_ACTION")
                self.assertEqual(before, self.account())
        for key in ("market", "side", "notional_size", "stop_price"):
            bad = copy.deepcopy(ticket)
            bad.pop(key)
            self.assertFalse(self.e.sniper.execute(bad))
        self.e.current["markets"]["BTC"]["mid_price"] *= 1.002
        self.assertFalse(self.e.sniper.execute(ticket))
        self.assertEqual(before, self.account())
        self.e.current["markets"]["BTC"]["mid_price"] = ticket["entry_price"]
        self.assertTrue(self.e.sniper.execute(ticket))
        self.assertFalse(self.e.sniper.execute(ticket))
        self.assertEqual(self.e.state["counters"]["trades"], 1)

    def test_scaled_take_profit(self):
        t = self.open()
        entry = t["entry_price"]
        expected_remaining = [0.60, 0.25, 0.0]
        for (fraction, target), remaining in zip(p.TP_PLAN, expected_remaining):
            self.advance(price=entry * (1 + target))
            if remaining:
                pos = self.e.state["open_positions"]["BTC"]
                self.assertAlmostEqual(pos["remaining_quantity"] / pos["quantity"], remaining)
                self.assertEqual(pos["stop_price"], t["stop_price"])
            else:
                self.assertFalse(self.e.state["open_positions"])
        self.assertEqual(len(self.events("TAKE_PROFIT")), 3)
        s = self.e.state
        self.assertEqual(s["counters"]["wins"], 1)
        closed = s["closed_trades"][-1]
        self.assertAlmostEqual(s["cash"], 1000 + closed["gross_pnl"] - closed["fees"] - closed["slippage"])
        self.assertAlmostEqual(closed["net_pnl"], closed["gross_pnl"] - closed["fees"] - closed["slippage"])

    def test_gap_through_all_targets_still_closes_in_pieces(self):
        t = self.open()
        self.advance(price=t["entry_price"] * 1.02)
        exits = self.events("TAKE_PROFIT")
        self.assertEqual(len(exits), 3)
        self.assertEqual([x["details"]["tranche"] for x in exits], [1, 2, 3])
        self.assertFalse(self.e.state["open_positions"])

    def test_stop_closes_remainder_after_partial_profit(self):
        t = self.open()
        self.advance(price=t["entry_price"] * 1.0035)
        self.assertEqual(self.e.state["open_positions"]["BTC"]["stop_price"], t["stop_price"])
        self.advance(price=t["stop_price"])
        self.assertFalse(self.e.state["open_positions"])
        self.assertIn("BTC", self.e.state["cooldowns"])

    def append(self, raw):
        with self.feed.open("a") as f:
            f.write(json.dumps(raw) + "\n")

    def test_persistence_restart_and_duplicate_ticks(self):
        self.i = 0
        for j in range(60):
            self.append(self.record(price=100 * (1 + 0.004 * j / 60), volume=100 + (j % 2) * 10,
                                    minutes=0 if j == 0 else 1))
        self.append(self.record(price=100.4, volume=200))
        with mock.patch.object(p.os, "fsync"):
            self.e = self.engine(persist=True)
            self.e.tick()
            self.assertEqual(self.e.state["counters"]["trades"], 1)
            saved = json.loads(self.state.read_text())
            self.assertEqual(saved["mode"], "PAPER")
            self.assertIn("summary", saved)
            lines = self.ledger.read_text().splitlines()
            self.e.tick()
            self.assertEqual(lines, self.ledger.read_text().splitlines())

            self.e = self.engine(persist=True)
            self.e.tick()
            self.assertEqual(self.e.state["counters"]["trades"], 1)
            self.assertIn("BTC", self.e.state["open_positions"])
            self.append(self.record(price=100.0))
            self.e.tick()
            self.assertFalse(self.e.state["open_positions"])
            self.assertIn("BTC", json.loads(self.state.read_text())["cooldowns"])

        entries = [json.loads(x) for x in self.ledger.read_text().splitlines()]
        self.assertEqual(len(entries), len({x["event_id"] for x in entries}))
        for x in entries:
            for k in ("time", "market", "stage", "reason", "result"):
                self.assertIn(k, x)
            p.datetime.fromisoformat(x["time"])

    def test_pending_ledger_events_recover_without_duplicates(self):
        with mock.patch.object(p.os, "fsync"):
            self.e = self.engine(persist=True)
            self.e.scribe.log("BTC", "SCRIBE", "TEST", "test", "OK")
            self.e.scribe.log("ETH", "SCRIBE", "TEST", "test", "OK")
            self.e.state["pending_ledger_offset"] = 0
            p.atomic_json(self.state, self.e.state)
            first = self.e.state["pending_events"][0]
            self.ledger.write_text(json.dumps(first) + "\n" + '{"partial":')
            self.e = self.engine(persist=True)
        entries = [json.loads(x) for x in self.ledger.read_text().splitlines()]
        self.assertEqual([x["market"] for x in entries], ["BTC", "ETH"])
        self.assertFalse(self.e.state["pending_events"])

    def test_partial_feed_line_is_read_only_after_completion(self):
        raw = json.dumps(self.record(minutes=0))
        self.feed.write_text(raw[:20])
        tail = p.FeedTailer(self.feed)
        self.assertEqual(tail.read(), [])
        with self.feed.open("a") as f:
            f.write(raw[20:] + "\n")
        self.assertEqual(len(tail.read()), 1)
        self.assertEqual(tail.read(), [])

    def test_stale_live_feed_does_not_trade(self):
        self.warmup()
        self.e.replay = False
        with mock.patch.object(p, "wall_ms", return_value=self.t0 + 1000 * p.MINUTE):
            self.e.process(self.compact(self.record(price=100.4, volume=200)))
        self.assertFalse(self.e.state["open_positions"])
        self.assertEqual(self.e.state["counters"]["total_ideas"], 0)

    def test_single_instance_lock(self):
        lock = self.dir / "engine.lock"
        with p.InstanceLock(lock):
            with self.assertRaises(SystemExit):
                with p.InstanceLock(lock):
                    self.fail("second instance acquired lock")
        with p.InstanceLock(lock):
            pass

    def test_paper_only_lock(self):
        self.assertEqual(p.NO_REAL_ORDERS_UNTIL, "2027-01-02T23:59:59-05:00")
        with self.assertRaises(PermissionError):
            p.assert_paper("LIVE")
        tree = ast.parse((ROOT / "paper_fund_engine.py").read_text())
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(a.name.split(".")[0] for a in node.names)
            elif isinstance(node, ast.ImportFrom):
                imported.add((node.module or "").split(".")[0])
        self.assertFalse(imported & {"hyperliquid", "requests", "urllib", "http", "socket", "websocket", "eth_account"})
        result = subprocess.run(
            [sys.executable, str(ROOT / "paper_fund_engine.py"), "--mode", "LIVE"],
            capture_output=True, text=True,
        )
        self.assertNotEqual(result.returncode, 0)

    def test_corrupt_state_is_not_overwritten(self):
        self.state.write_text("{broken")
        with self.assertRaises(json.JSONDecodeError):
            self.engine(persist=True)
        self.assertEqual(self.state.read_text(), "{broken")

    def test_replay_real_feed_read_only(self):
        source = p.FEED
        self.assertTrue(source.exists())
        # Snapshot complete records so the running poller cannot affect this replay.
        data = source.read_bytes()
        data = data[:data.rfind(b"\n") + 1]
        snapshot = self.dir / "real_snapshot.jsonl"
        snapshot.write_bytes(data)

        def forbidden_write(*args, **kwargs):
            raise AssertionError("Dry-run replay attempted to write state")

        with mock.patch.object(p, "atomic_json", side_effect=forbidden_write):
            engine, events, count = p.replay_feed(snapshot)
        self.assertGreater(count, 0)
        self.assertEqual(snapshot.read_bytes(), data)
        self.assertEqual(engine.feed.errors, 0)
        self.assertEqual(set(engine.state["markets"]), set(p.MARKETS))
        self.assertEqual(engine.state["mode"], "PAPER")
        self.assertFalse(engine.state_path.exists())
        self.assertFalse(engine.ledger_path.exists())
        self.assertLessEqual(len(engine.state["open_positions"]), 1)

        # Independently verify that no idea occurred before 60 continuous minutes.
        starts, previous, first_seen = {}, {}, {}
        eligible = {}
        for line in data.splitlines():
            if not line.strip():
                continue
            r = json.loads(line)
            ts = r["timestamp_ms"]
            for m in p.MARKETS:
                d = r["markets"].get(m) or {}
                price = p.positive(d.get("mid_price"))
                if price is None:
                    starts.pop(m, None)
                    previous.pop(m, None)
                    continue
                prev = previous.get(m)
                symbol = d.get("symbol")
                if m not in first_seen or first_seen[m][1] != symbol:
                    first_seen[m] = (ts, symbol)
                gap = prev is None or ts - prev[0] > p.MAX_GAP_MS or symbol != prev[1]
                if gap:
                    starts[m] = ts
                bf = d.get("candle_backfill")
                if (gap or ts - starts[m] < p.HOUR) and isinstance(bf, dict):
                    pts = bf.get("points") or []
                    times = [int(row[0]) for row in pts]
                    valid = (
                        r.get("read_only") is True
                        and bf.get("source") == "Hyperliquid candleSnapshot 1m"
                        and bf.get("symbol") == symbol
                        and len(times) >= 60
                        and times[0] <= ts - p.HOUR
                        and 0 <= ts - times[-1] <= 2 * p.MINUTE
                        and all(b - a == p.MINUTE for a, b in zip(times, times[1:]))
                    )
                    if valid:
                        recovered = [t for t in times if t < ts]
                        if len(recovered) >= 60:
                            starts[m] = max(recovered[0], first_seen[m][0])
                previous[m] = (ts, symbol)
                eligible[(m, p.iso(ts))] = ts - starts[m] >= p.HOUR
        for event in events:
            if event["event"] == "IDEA":
                self.assertTrue(eligible[(event["market"], event["feed_time"])])
        for m in p.MARKETS:
            expected = (previous[m][0] - starts[m]) / p.MINUTE if m in starts else 0
            self.assertAlmostEqual(engine.state["markets"][m]["watch_minutes"], round(expected, 2))


if __name__ == "__main__":
    unittest.main()
