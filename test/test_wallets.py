"""🔎 Сканер кошельков (v8.0): разбор слагов, итог кошелька в рынке, отбор, паспорт, обстановка, поиск рынков и
разбор сделок на поддельном API (страницы по курсору, 429, пачка не влезла), наблюдение, меню, выгрузка, миграция."""
import asyncio
import csv
import io
import json
import os
import random
import tempfile
import unittest
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from unittest import mock

import pandas as pd

from config import settings
from src import binance_feed, pm_api, reporting, runtime_state as rt, storage, telegram_ui as ui, wallets as wx

NOW = 1_796_000_000.0                       # 2026-11-30 (UTC), рынки — в прошлом
W1 = "0x" + "a1" * 20
W2 = "0x" + "b2" * 20
W3 = "0x" + "c3" * 20
UTC = timezone.utc


def run(coro):
    return asyncio.run(coro)


def tr(wallet, cid, oi, side, price, size, ts, tx=None, slug="", outcome=None, name=""):
    """Строка сделки Data API v2."""
    return {"proxy_wallet": wallet, "condition_id": cid, "outcome_index": oi, "side": side, "price": price,
            "size": size, "timestamp": ts, "transaction_hash": tx or f"0x{abs(hash((wallet, cid, side, ts, size))):x}",
            "outcome": outcome or ("Up" if oi == 0 else "Down"), "slug": slug, "name": name, "pseudonym": "Pseudo"}


def gm(slug, cid, end, up_wins=True, closed=True, outcomes=("Up", "Down"), final=True):
    """Рынок Gamma."""
    if final:
        win = outcomes.index("Up" if up_wins else "Down")
        prices = ["1" if i == win else "0" for i in range(2)]
    else:
        prices = ["0.55", "0.45"]
    return {"slug": slug, "conditionId": cid, "outcomes": json.dumps(list(outcomes)),
            "outcomePrices": json.dumps(prices), "endDate": pm_api.iso(end), "closed": closed}


class FakeApi:
    """Поддельные Gamma и Data API v2: фильтры, страницы по курсору, сбои по заказу."""

    def __init__(self):
        self.markets = []
        self.trades = defaultdict(list)         # рынок → строки тейкеров
        self.maker = defaultdict(list)          # рынок → мейкерские строки
        self.user = {}                          # кошелёк → (все строки, строки тейкером)
        self.calls = []
        self.page = 3
        self.fail = []

    async def __call__(self, url, params):
        self.calls.append((url, list(params)))
        if self.fail:
            return self.fail.pop(0), {"Retry-After": "2"}, None
        p, multi = {}, defaultdict(list)
        for k, v in params:
            p[k] = v
            multi[k].append(v)
        if url.endswith("/markets"):
            rows = [m for m in self.markets if m.get("closed", True) == (p.get("closed", "false") == "true")]
            if multi.get("slug"):
                rows = [m for m in rows if m["slug"] in multi["slug"]]
            if multi.get("condition_ids"):
                rows = [m for m in rows if m["conditionId"] in multi["condition_ids"]]
            if "end_date_min" in p:
                rows = [m for m in rows if p["end_date_min"] <= m["endDate"] <= p["end_date_max"]]
            off, lim = int(p.get("offset", 0)), int(p.get("limit", 100))
            return 200, {}, rows[off:off + lim]
        if url.endswith("/v2/trades"):
            if "condition" in p:
                cids = p["condition"].split(",")
                assert len(cids) <= 20
                rows = [r for c in cids for r in self.trades[c]]
                if p.get("taker_only") == "false":
                    rows += [r for c in cids for r in self.maker[c]]
                if p.get("filter_type") == "CASH":
                    rows = [r for r in rows if r["price"] * r["size"] >= float(p["filter_amount"])]
            else:
                all_, tk = self.user.get(p["user"], ([], []))
                rows = tk if p.get("taker_only") == "true" else all_
                if "start" in p:
                    rows = [r for r in rows if r["timestamp"] >= int(p["start"])]
            rows = sorted(rows, key=lambda r: -r["timestamp"])
            cur = int(p.get("cursor", 0))
            chunk = rows[cur:cur + self.page]
            nxt = str(cur + self.page) if cur + self.page < len(rows) else None
            return 200, {}, {"data": chunk, "pagination": {"has_more": nxt is not None, "next_cursor": nxt,
                                                           "limit": self.page, "offset": cur}}
        return 404, {}, None


class Base(unittest.TestCase):
    PATCH = dict(SCAN_COINS="btc,eth,sol,xrp,doge,hype,bnb", SCAN_TFS="5m,15m,1h,4h,1d", SCAN_DAYS=30,
                 SCAN_RPS=10000.0, GAMMA_RPS=10000.0, SCAN_BATCH=20, SCAN_MAX_PAGES=300, SCAN_MIN_FILL_USD=1.0,
                 SCAN_NEED="5m:100,15m:60,1h:40,4h:20,1d:10", SCAN_MIN_COST=1000.0, SCAN_MIN_ROI=2.0,
                 SCAN_MIN_T=3.0, SCAN_MIN_GOOD_DAYS=60.0, SCAN_MAX_DD=50.0, PROFILE_DAYS=7, PROFILE_MAX_PAGES=60,
                 SCAN_PROFILE_TOP=15, PROFILE_EVERY_H=12.0, WATCH_MAX=20, TAKER_FEE_BTC=0.05, TAKER_FEE_OTHER=0.01)

    def setUp(self):
        self._old = {k: getattr(settings, k) for k in self.PATCH}
        for k, v in self.PATCH.items():
            setattr(settings, k, v)
        storage.init_db(":memory:")
        rt.reset_cache()
        wx.state.update(slices=None, last_score=0.0, since_score=0, processed=0, batches=0, splits=0, profiling="",
                        last_error="", last_pending=0.0, last_house=0.0)
        wx.profile_queue.clear()
        wx._bsize.clear()
        self.api = FakeApi()
        self._tr = mock.patch.object(pm_api, "transport", self.api)
        self._tr.start()
        self.slept = []

        async def nosleep(s):
            self.slept.append(s)
        self._sl = mock.patch.object(pm_api, "sleep", nosleep)
        self._sl.start()
        pm_api.stats.update(calls=0, errors=0, r429=0, last_error="", slow=1.0)
        for lim in pm_api._limits.values():
            lim._next = 0.0
            lim._lock = None

    def tearDown(self):
        self._tr.stop()
        self._sl.stop()
        for k, v in self._old.items():
            setattr(settings, k, v)
        pm_api.stats["slow"] = 1.0


def mk_market(cid, coin="btc", tf="5m", start=None, winner=0, up_idx=0, status="new"):
    start = start if start is not None else int(NOW // 300 * 300) - 3600
    return dict(cid=cid, slug=f"{coin}-updown-{tf}-{start}", coin=coin, tf=tf, start=start,
                end=start + wx.TF_SEC[tf], up_idx=up_idx, winner=winner, status=status)


# ------------------------------------------------------------------ слаги ----

class TestClassify(Base):
    def test_short_slugs(self):
        self.assertEqual(wx.classify("btc-updown-5m-1765000200"),
                         dict(coin="btc", tf="5m", start=1765000200, end=1765000500))
        self.assertEqual(wx.classify("ETH-updown-15m-1765000800")["end"], 1765001700)
        self.assertEqual(wx.classify("sol-updown-4h-1785240000")["end"], 1785254400)
        self.assertIsNone(wx.classify("btc-updown-5m-abc"))
        self.assertIsNone(wx.classify("will-bitcoin-hit-100k"))
        self.assertIsNone(wx.classify(""))

    def test_hourly_et_with_dst(self):
        end = int(datetime(2026, 12, 9, 14, tzinfo=UTC).timestamp())        # 9:00 ET зимой = 14:00 UTC
        c = wx.classify("bitcoin-up-or-down-december-9-8am-et", end)
        self.assertEqual((c["coin"], c["tf"]), ("btc", "1h"))
        self.assertEqual(c["start"], int(datetime(2026, 12, 9, 13, tzinfo=UTC).timestamp()))
        self.assertEqual(c["end"], end)
        summer = wx.classify("ethereum-up-or-down-july-4-12pm-et", None, datetime(2026, 7, 5, tzinfo=UTC).timestamp())
        self.assertEqual(summer["start"], int(datetime(2026, 7, 4, 16, tzinfo=UTC).timestamp()))   # летом UTC−4
        midnight = wx.classify("solana-up-or-down-march-2-12am-et", None, datetime(2026, 3, 2, 12, tzinfo=UTC).timestamp())
        self.assertEqual(midnight["start"], int(datetime(2026, 3, 2, 5, tzinfo=UTC).timestamp()))
        # конец декабря, а сейчас уже январь — год берём ближайший
        dec = wx.classify("dogecoin-up-or-down-december-31-11pm-et", None,
                          datetime(2027, 1, 1, 6, tzinfo=UTC).timestamp())
        self.assertEqual(dec["start"], int(datetime(2027, 1, 1, 4, tzinfo=UTC).timestamp()))
        self.assertIsNone(wx.classify("bitcoin-up-or-down-smarch-9-8am-et", end))
        self.assertIsNone(wx.classify("bitcoin-up-or-down-december-9-13pm-et", end))

    def test_plural(self):
        self.assertEqual([wx.nmk(n) for n in (1, 3, 5, 11, 21, 1582, 112)],
                         ["1 рынок", "3 рынка", "5 рынков", "11 рынков", "21 рынок", "1 582 рынка", "112 рынков"])

    def test_hourly_slug_round_trip(self):
        for coin in ("btc", "eth", "hype", "bnb"):
            for k in range(0, 24 * 400, 37):
                start = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()) // 3600 * 3600 + k * 3600
                slug = wx.hourly_slug(coin, start)
                self.assertEqual(wx.classify(slug, start + 3600)["start"], start, slug)

    def test_daily(self):
        end = int(datetime(2026, 12, 9, 17, tzinfo=UTC).timestamp())
        c = wx.classify("bitcoin-up-or-down-on-december-9", end)
        self.assertEqual((c["tf"], c["start"], c["end"]), ("1d", end - 86400, end))
        c = wx.classify("xrp-up-or-down-on-december-9", None, datetime(2026, 12, 10, tzinfo=UTC).timestamp())
        self.assertEqual(c["end"], int(datetime(2026, 12, 9, 17, tzinfo=UTC).timestamp()))   # полдень ET (оценка)
        self.assertTrue(wx.updown("bnb-up-or-down-on-december-9-2026"))
        self.assertFalse(wx.updown("bitcoin-above-100k-on-december-9"))


class TestParseMarket(Base):
    def test_winner_and_order_of_outcomes(self):
        s = 1765000200
        m = wx.parse_market(gm(f"btc-updown-5m-{s}", "0xc1", s + 300, up_wins=False))
        self.assertEqual((m["up_idx"], m["winner"], m["status"], m["start"]), (0, 1, "new", s))
        m = wx.parse_market(gm(f"eth-updown-15m-{s}", "0xc2", s + 900, up_wins=True, outcomes=("Down", "Up")))
        self.assertEqual((m["up_idx"], m["winner"]), (1, 1))

    def test_pending_and_filters(self):
        s = 1765000200
        self.assertEqual(wx.parse_market(gm(f"btc-updown-5m-{s}", "0xc1", s + 300, final=False))["status"], "pending")
        row = gm(f"btc-updown-5m-{s}", "0xc1", s + 300)
        row["outcomePrices"] = json.dumps(["0.995", "0.005"])           # торги кончились, но итога ещё нет
        self.assertIsNone(wx.parse_market(row)["winner"])
        self.assertIsNone(wx.parse_market({"slug": f"btc-updown-5m-{s}", "outcomes": "[]"}))       # нет conditionId
        settings.SCAN_COINS = "btc"
        settings.SCAN_TFS = "5m"
        self.assertIsNone(wx.parse_market(gm(f"eth-updown-5m-{s}", "0xc3", s + 300)))
        self.assertIsNone(wx.parse_market(gm(f"btc-updown-15m-{s}", "0xc4", s + 900)))
        self.assertEqual(wx.coins(), ["btc"])

    def test_expected_slugs(self):
        t0 = 1765000800                                   # кратно 900 и 3600? 1765000800 / 3600 = 490278
        slugs = wx.expected_slugs(t0)
        self.assertEqual(sum(1 for s in slugs if "-5m-" in s), 3 * 7)
        self.assertEqual(sum(1 for s in slugs if "-15m-" in s), 7)
        self.assertEqual(sum(1 for s in slugs if "-up-or-down-" in s), 7)      # час кончается ровно на t0
        self.assertIn(f"btc-updown-15m-{t0 - 900}", slugs)
        self.assertEqual(len(wx.expected_slugs(t0 + 900)), 3 * 7 + 7)          # без часовых


# --------------------------------------------------------- итог в рынке ----

class TestAcc(Base):
    M = {"m1": dict(coin="btc", winner=0), "m2": dict(coin="btc", winner=1), "e1": dict(coin="eth", winner=0)}

    def res(self, rows, markets=None, is_taker=None):
        return wx.market_results([pm_api.norm_trade(r) for r in rows], markets or self.M, is_taker)

    def test_buy_and_hold_with_fee(self):
        r = self.res([tr(W1, "m1", 0, "BUY", 0.6, 100, 10), tr(W1, "m2", 0, "BUY", 0.6, 100, 10)])
        self.assertAlmostEqual(r[(W1, "m1")]["pnl"], -60 - 1.2 + 100)
        self.assertAlmostEqual(r[(W1, "m2")]["pnl"], -61.2)
        self.assertAlmostEqual(r[(W1, "m1")]["cost"], 60)
        self.assertEqual(r[(W1, "m1")]["first"], (10, 0.6, 0))
        self.assertFalse(r[(W1, "m1")]["sold"])
        e = self.res([tr(W1, "e1", 1, "BUY", 0.3, 10, 5)])[(W1, "e1")]
        self.assertAlmostEqual(e["fee"], 0.01 * 0.3 * 0.7 * 10)
        self.assertAlmostEqual(e["pnl"], -3 - e["fee"])

    def test_sell_before_end_both_sides_and_order(self):
        rows = [tr(W1, "m2", 0, "BUY", 0.6, 100, 10), tr(W1, "m2", 0, "SELL", 0.9, 100, 50),
                tr(W2, "m1", 0, "BUY", 0.5, 100, 10), tr(W2, "m1", 1, "BUY", 0.45, 100, 20)]
        a = self.res(rows)
        b = self.res(random.Random(3).sample(rows, len(rows)))
        self.assertEqual({k: round(v["pnl"], 9) for k, v in a.items()}, {k: round(v["pnl"], 9) for k, v in b.items()})
        self.assertAlmostEqual(a[(W1, "m2")]["pnl"], 30 - 1.2 - 0.45)        # продал до конца — исход не важен
        self.assertTrue(a[(W1, "m2")]["sold"])
        self.assertTrue(a[(W2, "m1")]["both"])
        self.assertAlmostEqual(a[(W2, "m1")]["cost"], 95)
        self.assertAlmostEqual(a[(W2, "m1")]["pnl"], 5 - 0.05 * (0.25 * 100 + 0.45 * 0.55 * 100))

    def test_sale_from_split_is_a_short(self):
        r = self.res([tr(W1, "m1", 0, "SELL", 0.4, 100, 30), tr(W1, "m2", 0, "SELL", 0.4, 100, 30)])
        fee = 0.05 * 0.4 * 0.6 * 100
        self.assertAlmostEqual(r[(W1, "m1")]["pnl"], 40 - fee - 100)         # продал Up из сплита, Up выиграл
        self.assertAlmostEqual(r[(W1, "m2")]["pnl"], 40 - fee)               # … Down выиграл: оставшийся Down = $1
        self.assertAlmostEqual(r[(W1, "m1")]["cost"], 60)                    # то же, что купить Down по 0.60
        self.assertEqual(r[(W1, "m1")]["first"], (30, 0.6, 1))
        self.assertFalse(r[(W1, "m1")]["both"])
        self.assertFalse(r[(W1, "m1")]["sold"])

    def test_fee_rates(self):
        self.assertEqual(wx.fee_rate("btc", "5m"), 0.05)
        self.assertEqual(wx.fee_rate("btc", "15m"), 0.05)
        self.assertEqual(wx.fee_rate("btc", "1h"), 0.01)                   # часовые и дольше — 0.01 и у BTC
        self.assertEqual(wx.fee_rate("eth", "5m"), 0.01)
        r = self.res([tr(W1, "h1", 0, "BUY", 0.5, 100, 1)], {"h1": dict(coin="btc", tf="1h", winner=0)})
        self.assertAlmostEqual(r[(W1, "h1")]["fee"], 0.01 * 0.25 * 100)

    def test_maker_rows_pay_no_fee(self):
        rows = [tr(W1, "m1", 0, "BUY", 0.6, 100, 10, tx="0xm"), tr(W1, "m1", 0, "BUY", 0.6, 50, 11, tx="0xt")]
        r = self.res(rows, is_taker=lambda t: t["tx"] == "0xt")[(W1, "m1")]
        self.assertAlmostEqual(r["fee"], 0.05 * 0.24 * 50)
        self.assertAlmostEqual(r["maker_usd"], 60)
        self.assertEqual(r["nbuys"], 2)

    def test_aggregate(self):
        markets = {"m1": mk_market("m1", start=86400 * 20000), "m2": mk_market("m2", start=86400 * 20000 + 300,
                                                                                winner=1)}
        res = wx.market_results([pm_api.norm_trade(r) for r in (
            tr(W1, "m1", 0, "BUY", 0.5, 10, 1), tr(W1, "m2", 0, "BUY", 0.5, 10, 2))], markets)
        rows = wx.aggregate(res, markets)
        self.assertEqual(len(rows), 1)
        w, day, tf, coin, n, pnl, pnl2, cost, wins, fee, fills, both, sold = rows[0]
        self.assertEqual((w, day, tf, coin, n, wins, fills), (W1, 20000, "5m", "btc", 2, 1, 2))
        p1, p2 = 5 - 0.125, -5 - 0.125
        self.assertAlmostEqual(pnl, p1 + p2)
        self.assertAlmostEqual(pnl2, p1 * p1 + p2 * p2)
        self.assertAlmostEqual(cost, 10)


# ---------------------------------------------------------------- отбор ----

class TestJudgeAndScore(Base):
    def test_judge_reasons(self):
        daily = [(d, 10.0) for d in range(10)]
        ok = wx.judge(200, 100.0, 200 * 1.0, 2000.0, daily, 100)
        self.assertEqual(ok["passed"], 1, ok["why"])
        self.assertIn("мало рынков", wx.judge(50, 100, 200, 2000, daily, 100)["why"])
        self.assertEqual(wx.judge(200, -5, 200, 2000, daily, 100)["why"], "в минусе")
        self.assertIn("мало вложено", wx.judge(200, 100, 200, 500, daily, 100)["why"])
        self.assertIn("доходность", wx.judge(200, 30, 200, 2000, daily, 100)["why"])
        self.assertIn("везением", wx.judge(200, 100, 200 * 100.0, 2000, daily, 100)["why"])
        self.assertIn("мало дней", wx.judge(200, 100, 200, 2000, daily[:3], 100)["why"])
        bad_days = [(d, 40.0 if d < 3 else -2.0) for d in range(10)]
        self.assertIn("дней в плюсе", wx.judge(200, 106, 200, 2000, bad_days, 100)["why"])
        dd = [(0, 100.0), (1, -70.0), (2, 30.0), (3, 30.0), (4, 10.0), (5, 5.0)]
        self.assertIn("просадка", wx.judge(200, 105, 200, 2000, dd, 100)["why"])
        halves = [(0, -5.0), (1, -5.0), (2, -5.0), (3, 1.0), (4, 30.0), (5, 30.0), (6, 30.0), (7, 30.0)]
        settings.SCAN_MIN_GOOD_DAYS = 50.0
        self.assertIn("половин", wx.judge(200, 106, 200, 2000, halves, 100)["why"])

    def test_score_from_days(self):
        day0 = int(NOW // 86400)
        rows = []
        rng = random.Random(7)
        for d in range(20):                       # W1: 20 дней по 10 рынков, стабильно чуть в плюсе
            ps = [rng.choice((0.9, 0.9, 0.9, -0.4)) * 10 for _ in range(10)]
            rows.append((W1, day0 - d, "5m", "btc", 10, sum(ps), sum(p * p for p in ps), 100.0, 7, 1.0, 12, 0, 0))
        rows.append((W2, day0 - 1, "5m", "eth", 150, 500.0, 150 * 400.0, 3000.0, 60, 5.0, 150, 0, 0))   # один день
        rows.append((W3, day0 - 1, "1h", "btc", 5, 50.0, 500.0, 2000.0, 4, 1.0, 5, 0, 0))               # мало рынков
        rows.append((W3, day0 - 40, "5m", "btc", 500, 5000.0, 50000.0, 20000.0, 400, 1.0, 500, 0, 0))   # давно
        storage.wx_commit_batch([], rows, [(W1, "Alpha", "")], NOW)
        out = {(r["wallet"], r["tf"]): r for r in wx.score(storage.conn(), NOW)}
        self.assertEqual(out[(W1, "5m")]["passed"], 1, out[(W1, "5m")]["why"])
        self.assertEqual(out[(W1, "5m")]["rank"], 1)
        self.assertEqual(out[(W1, "5m")]["coins"], "btc 200")
        self.assertEqual(out[(W2, "5m")]["passed"], 0)
        self.assertNotIn((W3, "1h"), out)
        self.assertNotIn((W3, "5m"), out)
        run(wx.run_score(NOW))
        self.assertEqual(storage.wx_strat_count(), 1)
        self.assertEqual(storage.wx_strat_list()[0]["wallet"], W1)
        self.assertIn("Alpha", wx.main_text(NOW))


# ------------------------------------------------- обстановка и паспорт ----

def line_kl(start, minutes, p0=100000.0, step=10.0):
    """Свечи: цена растёт на step за минуту, high/low ± 5."""
    kl = {}
    for i in range(minutes):
        o = p0 + i * step
        kl[start + 60 * i] = (o, o + step + 5, o - 5, o + step)
    return kl


class TestContext(Base):
    def test_distance_atr_momentum(self):
        s = 1765000200
        kl = line_kl(s - 1800, 60)                          # на начале окна цена 100300
        c = wx.context(kl, s + 240, s, "UP")
        self.assertAlmostEqual(c["dist_pct"], round(40 / 100300 * 100, 4))
        self.assertAlmostEqual(c["dist_atr"], round(40 / 20, 3))          # ATR = 20 (диапазон 20 каждую минуту)
        self.assertGreater(c["mom60"], 0)
        d = wx.context(kl, s + 240, s, "DOWN")
        self.assertAlmostEqual(d["dist_pct"], -c["dist_pct"])
        self.assertLess(d["mom300"], 0)
        pre = wx.context(kl, s - 100, s, "UP")              # до начала окна страйка нет
        self.assertIsNone(pre["dist_pct"])
        self.assertIsNotNone(pre["mom60"])
        self.assertEqual(wx.context({}, s, s, "UP")["dist_pct"], None)

    def test_klines_paging(self):
        calls = []

        async def fake(sym, limit=1000, interval="1m", start_time_ms=None):
            calls.append(start_time_ms)
            t = start_time_ms // 1000
            n = min(limit, max(0, (1765100000 - t) // 60))
            rows = [[(t + 60 * i) * 1000, 1.0, 2.0, 0.5, 1.5] for i in range(n)]
            return pd.DataFrame(rows, columns=["open_time", "open", "high", "low", "close"])
        with mock.patch.object(binance_feed, "get_klines", fake):
            kl = run(wx.klines("btc", 1765000000, 1765090000))
        self.assertEqual(len(calls), 2)
        self.assertEqual(min(kl), 1765000000 // 60 * 60)
        self.assertEqual(kl[1765000020], (1.0, 2.0, 0.5, 1.5))


def entry(i, tf="5m", t_left=40, price=0.92, dist=0.08, atr=1.5, pnl=0.8, cost=10.0, sold=0, both=0, side="UP"):
    s = 1765000200 + i * 300
    return dict(wallet=W1, cid=f"m{i}", slug="", coin="btc", tf=tf, start=s, end=s + 300, first_ts=s + 300 - t_left,
                t_left=t_left, side=side, price=price, cost=cost, pnl=pnl, win=int(pnl > 0), maker_share=0.0,
                both_=both, sold=sold, buys=1, usd=cost, maker_usd=0.0, dist_pct=dist, dist_atr=atr, mom60=0.01,
                mom300=0.02)


class TestPassport(Base):
    def test_late_favourite_rule(self):
        es = [entry(i, t_left=20 + i % 30, price=0.90 + (i % 5) / 100, dist=0.05 + (i % 10) / 100) for i in range(100)]
        es.append(entry(200, tf="15m"))
        p = wx.passport(es)
        self.assertEqual((p["tf"], p["markets"], p["all_markets"]), ("5m", 100, 101))
        self.assertIn("поздний вход", p["tags"])
        self.assertIn("берёт фаворита", p["tags"])
        self.assertIn("по ходу цены", p["tags"])
        self.assertEqual(p["lead"], 100.0)
        r = p["rule"]
        self.assertLessEqual(r["t_to"], r["t_from"])
        self.assertGreater(r["min_dist"], 0)
        self.assertIn("15m", p["by_tf"])
        txt = "\n".join(wx.passport_lines(p))
        self.assertIn("правило для повтора", txt)

    def test_martingale_and_maker(self):
        es = []
        for i in range(40):
            loss_before = i > 0 and es[-1]["pnl"] < 0
            es.append(entry(i, pnl=-10 if i % 4 == 0 else 1, cost=40 if loss_before else 10))
        for e in es:
            e["maker_usd"] = e["usd"]
        p = wx.passport(es, "5m")
        self.assertGreaterEqual(p["martingale"], 1.5)
        self.assertIn("после проигрыша повышает ставку", p["tags"])
        self.assertTrue(any(t.startswith("мейкер") for t in p["tags"]))
        self.assertEqual(wx.passport([]), {})


# ------------------------------------------------------ API: повторы ----

class TestApi(Base):
    def test_retry_on_429_and_5xx(self):
        self.api.fail = [429, 503]
        body = run(pm_api.get_json("https://x/markets", [("closed", "true")], service="gamma"))
        self.assertEqual(body, [])
        self.assertEqual(pm_api.stats["r429"], 1)
        self.assertGreater(pm_api.stats["slow"], 1.0)
        self.assertEqual(self.slept[:2], [2.0, 2.0])                         # Retry-After
        self.api.fail = [404]
        with self.assertRaises(pm_api.ApiError):
            run(pm_api.get_json("https://x/markets", [], service="gamma"))

    def test_trade_row_formats(self):
        base = tr(W1.upper().replace("0X", "0x"), "c1", 1, "buy", "0.42", "12.5", 1765000123)
        t = pm_api.norm_trade(base)
        self.assertEqual((t["wallet"], t["oi"], t["side"], t["price"], t["size"], t["ts"]),
                         (W1, 1, "BUY", 0.42, 12.5, 1765000123))
        self.assertEqual(pm_api.norm_trade(dict(base, timestamp="2025-12-06T05:48:43Z"))["ts"], 1765000123)
        self.assertEqual(pm_api.norm_trade(dict(base, timestamp=1765000123456))["ts"], 1765000123)
        self.assertEqual(pm_api.norm_trade(dict(base, timestamp="1765000123"))["ts"], 1765000123)
        no_idx = dict(base, outcome_index=None, outcome="Up")
        self.assertEqual(pm_api.norm_trade(no_idx)["oi"], 0)
        self.assertIsNone(pm_api.norm_trade(dict(base, outcome_index=999, outcome="Trump")))
        self.assertIsNone(pm_api.norm_trade(dict(base, price=1.0)))
        self.assertIsNone(pm_api.norm_trade(dict(base, timestamp=None)))
        camel = {"proxyWallet": W1, "conditionId": "c", "outcomeIndex": 0, "side": "SELL", "price": 0.5, "size": 2,
                 "timestamp": 1765000000, "transactionHash": "0xh"}
        self.assertEqual(pm_api.norm_trade(camel)["tx"], "0xh")

    def test_pages_until_cursor_is_empty(self):
        for i in range(10):
            self.api.trades["c1"].append(tr(W1, "c1", 0, "BUY", 0.5, 10, 100 + i))
        self.api.trades["c1"].append(tr(W2, "c1", 0, "BUY", 0.5, 1, 50))      # $0.50 — меньше порога
        rows, full = run(pm_api.trades(conditions=["c1"], min_usd=1.0))
        self.assertTrue(full)
        self.assertEqual(len(rows), 10)
        rows, full = run(pm_api.trades(conditions=["c1"], max_pages=2))
        self.assertFalse(full)
        self.assertEqual(len(rows), 6)
        url, params = self.api.calls[0]
        self.assertIn(("filter_type", "CASH"), params)
        self.assertIn(("taker_only", "true"), params)


# --------------------------------------------- рынки и разбор сделок ----

class TestScan(Base):
    def setup_slice(self, t0):
        """Кусок t0: BTC 5m ×3 и ETH 5m ×3 — решены, один BTC 15m ещё без итога, один не крипто."""
        for k, coin in enumerate(("btc", "eth")):
            for j in range(3):
                s = t0 + 300 * j - 300
                self.api.markets.append(gm(f"{coin}-updown-5m-{s}", f"0x{coin}{j}", s + 300, up_wins=(j != 1)))
        self.api.markets.append(gm(f"btc-updown-15m-{t0 - 900}", "0xp15", t0, final=False))
        self.api.markets.append({"slug": "will-it-rain", "conditionId": "0xrain", "outcomes": '["Yes","No"]',
                                 "outcomePrices": '["1","0"]', "endDate": pm_api.iso(t0 + 60), "closed": True})

    def test_next_slice_order(self):
        h = int((NOW - 120 - 900) // 900) * 900
        self.assertEqual(wx.next_slice(NOW), h)
        wx._slices()[h] = ("done", NOW)
        self.assertEqual(wx.next_slice(NOW), h - 900)
        wx._slices()[h - 900] = ("partial", NOW - 100)                      # досматривали 100 с назад — рано
        self.assertEqual(wx.next_slice(NOW), h - 1800)
        wx._slices()[h + 900] = ("done", NOW)
        self.assertEqual(wx.next_slice(NOW + 600), h - 900)                 # прошло 10 мин — снова он
        settings.SCAN_DAYS = 1
        for k in range(200):
            wx._slices()[h - 900 * k] = ("done", NOW)
        self.assertIsNone(wx.next_slice(NOW))

    def test_discover_and_process(self):
        t0 = int((NOW - 86400) // 900) * 900
        self.setup_slice(t0)
        self.api.markets.append(gm(f"sol-updown-5m-{t0}", "0xsol", t0 + 300))
        self.api.markets[-1]["endDate"] = pm_api.iso(t0 + 3 * 86400)      # дата конца в Gamma «кривая» — найдём по слагу
        added = run(wx.discover_slice(t0, NOW))
        self.assertEqual(added, 8)
        st = {r["cid"]: r["status"] for r in storage.conn().execute("SELECT cid, status FROM wx_markets")}
        self.assertEqual(st["0xp15"], "pending")
        self.assertEqual(st["0xsol"], "new")
        self.assertNotIn("0xrain", st)
        self.assertEqual(storage.wx_slice_get(t0)["status"], "done")
        # сделки: W1 покупает Up на каждом BTC-рынке по 0.6 на $60, W2 — Down по 0.4
        for j in range(3):
            cid = f"0xbtc{j}"
            self.api.trades[cid] += [tr(W1, cid, 0, "BUY", 0.6, 100, t0 + 100 * j, name="Ann"),
                                     tr(W2, cid, 1, "BUY", 0.4, 50, t0 + 100 * j + 1)]
        for j in range(3):
            cid = f"0xeth{j}"
            self.api.trades[cid] += [tr(W1, cid, 0, "BUY", 0.5, 10, t0 + 100 * j + 2)]
        n = run(wx.process_batch(NOW))
        self.assertEqual(n, 3)                                    # пачка — одна монета и таймфрейм, свежие первыми
        n2 = run(wx.process_batch(NOW))
        n3 = run(wx.process_batch(NOW))
        self.assertEqual(n + n2 + n3, 7)
        self.assertEqual(run(wx.process_batch(NOW)), 0)
        c = storage.conn()
        r = c.execute("SELECT * FROM wx_wd WHERE wallet=? AND coin='btc'", (W1,)).fetchone()
        fee = 0.05 * 0.24 * 100
        self.assertEqual(r["n"], 3)
        self.assertAlmostEqual(r["pnl"], 2 * (40 - fee) + (-60 - fee))     # j=1 — выиграл Down
        self.assertEqual(r["wins"], 2)
        self.assertEqual(storage.wx_name(W1), "Ann")
        m = storage.wx_market_get("0xbtc0")
        self.assertEqual((m["status"], m["rows"], m["wallets"], m["complete"]), ("done", 2, 2, 1))
        self.assertAlmostEqual(m["volume"], 60 + 20)
        # нерешённый рынок решился
        self.api.markets[6]["outcomePrices"] = json.dumps(["1", "0"])
        self.assertEqual(run(wx.recheck_pending(NOW)), 1)
        self.assertEqual(storage.wx_market_get("0xp15")["status"], "new")

    def test_fresh_slice_is_rechecked(self):
        t0 = int((NOW - 1500) // 900) * 900
        run(wx.discover_slice(t0, NOW))
        self.assertEqual(storage.wx_slice_get(t0)["status"], "partial")      # кончился меньше часа назад
        for k in range(1, 5):
            wx._slices()[t0 + 900 * k] = ("done", NOW)
        self.assertNotEqual(wx.next_slice(NOW + 60), t0)
        self.assertEqual(wx.next_slice(NOW + 700), t0)
        run(wx.discover_slice(t0, t0 + 900 + 3601))
        self.assertEqual(storage.wx_slice_get(t0)["status"], "done")

    def test_fresh_slice_takes_unclosed_markets_too(self):
        t0 = int((NOW - 1500) // 900) * 900
        self.api.markets.append(gm(f"btc-updown-5m-{t0}", "0xopen", t0 + 300, closed=False, final=False))
        self.api.markets.append(gm(f"eth-updown-5m-{t0}", "0xdone", t0 + 300))
        run(wx.discover_slice(t0, NOW))
        self.assertEqual(storage.wx_market_get("0xopen")["status"], "pending")
        self.assertEqual(storage.wx_market_get("0xdone")["status"], "new")
        old = int((NOW - 5 * 86400) // 900) * 900                       # старый кусок — только закрытые
        self.api.markets.append(gm(f"btc-updown-5m-{old}", "0xold", old + 300, closed=False, final=False))
        run(wx.discover_slice(old, NOW))
        self.assertIsNone(storage.wx_market_get("0xold"))

    def test_api_check(self):
        t0 = int((NOW - 1800) // 900) * 900
        self.api.markets.append(gm(f"btc-updown-5m-{t0}", "0xchk", t0 + 300))
        self.api.trades["0xchk"].append(tr(W1, "0xchk", 0, "BUY", 0.61, 20, t0 + 250))

        async def fake_kl(coin, a, b):
            return line_kl(int(a // 60 * 60), 10)
        with mock.patch.object(wx, "klines", fake_kl):
            txt = run(wx.api_check(NOW))
        self.assertIn("✅ Gamma: рынки за 15 мин — 1 крипто", txt)
        self.assertIn("✅ Data API", txt)
        self.assertIn("BUY Up 20 по 0.61", txt)
        self.assertIn("✅ Binance", txt)
        self.api.fail = [400]
        with mock.patch.object(wx, "klines", fake_kl):
            txt = run(wx.api_check(NOW))
        self.assertIn("⚠️ Gamma: ApiError", txt)

    def test_batch_that_does_not_fit_is_split(self):
        storage.wx_markets_add([mk_market(f"c{j}", start=int(NOW) - 7200 - 300 * j) for j in range(8)], NOW)
        for j in range(8):
            for i in range(9):
                self.api.trades[f"c{j}"].append(tr(W1, f"c{j}", 0, "BUY", 0.5, 10, 1000 + i))
        settings.SCAN_MAX_PAGES = 6                    # по 3 строки на странице: влезает 18 строк = 2 рынка
        self.assertEqual(run(wx.process_batch(NOW)), 1)          # не влезло — ничего не записали
        self.assertEqual(storage.conn().execute("SELECT COUNT(*) FROM wx_wd").fetchone()[0], 0)
        self.assertEqual(wx.state["splits"], 1)
        self.assertLess(wx._bsize[("btc", "5m")], 8)
        for _ in range(20):
            if not run(wx.process_batch(NOW)):
                break
        done = storage.conn().execute("SELECT COUNT(*), SUM(complete) FROM wx_markets WHERE status='done'").fetchone()
        self.assertEqual(done[0], 8)
        self.assertEqual(done[1], 8)
        self.assertEqual(storage.conn().execute("SELECT SUM(n) FROM wx_wd").fetchone()[0], 8)

    def test_market_ended_recently_waits(self):
        storage.wx_markets_add([mk_market("late", start=int(NOW) - 400)], NOW)
        self.assertEqual(run(wx.process_batch(NOW)), 0)                # конец меньше 15 мин назад
        self.assertEqual(run(wx.process_batch(NOW + 900)), 1)


# ------------------------------------------------------------- паспорт ----

class TestProfile(Base):
    def setUp(self):
        super().setUp()
        self.kl_calls = []

        async def fake_kl(coin, t0, t1):
            self.kl_calls.append((coin, t0, t1))
            return line_kl(int(t0 // 60 * 60), int((t1 - t0) // 60) + 2)
        self._kl = mock.patch.object(wx, "klines", fake_kl)
        self._kl.start()

    def tearDown(self):
        self._kl.stop()
        super().tearDown()

    def make_wallet(self, n=12):
        ms, all_, tk = [], [], []
        for j in range(n):
            s = int(NOW) - 86400 + 300 * j
            ms.append(mk_market(f"p{j}", start=s, winner=0 if j % 4 else 1))
            slug = f"btc-updown-5m-{s}"
            t = tr(W1, f"p{j}", 0, "BUY", 0.9, 20, s + 260, tx=f"0xt{j}", slug=slug)
            all_.append(t)
            tk.append(dict(t))
            if j % 3 == 0:                                                   # и лимиткой
                all_.append(tr(W1, f"p{j}", 0, "BUY", 0.88, 10, s + 200, tx=f"0xm{j}", slug=slug))
        all_.append(tr(W1, "0xsports", 0, "BUY", 0.5, 10, int(NOW) - 5000, slug="nba-lakers-celtics"))
        return ms, all_, tk

    def test_profile_roles_context_and_raw(self):
        ms, all_, tk = self.make_wallet()
        storage.wx_markets_add(ms[:-2], NOW)                                  # двух рынков в базе нет — спросит Gamma
        for m in ms[-2:]:
            self.api.markets.append(gm(m["slug"], m["cid"], m["end"], up_wins=m["winner"] == 0))
        self.api.user[W1] = (all_, tk)
        d = run(wx.build_profile(W1, NOW, keep_raw=True))
        self.assertEqual(d["markets"], 12)
        self.assertTrue(d["full"])
        self.assertAlmostEqual(d["maker"], round(4 * 8.8 / (12 * 18 + 4 * 8.8) * 100, 1))
        self.assertEqual(d["lead"], 100.0)                                    # цена растёт, покупает Up
        self.assertEqual((d["t50"], d["t90"]), (40, 100))                     # где лимитка — первая покупка за 100 с
        e = storage.conn().execute("SELECT * FROM wx_entries WHERE wallet=? ORDER BY first_ts", (W1,)).fetchall()
        self.assertEqual(len(e), 12)
        self.assertIsNotNone(e[0]["dist_atr"])
        raw = storage.wx_trades_for(W1, 100)
        self.assertEqual(len(raw), 16)
        self.assertEqual(sum(1 for r in raw if r["role"] == "maker"), 4)
        self.assertNotIn("0xsports", {r["cid"] for r in raw})
        self.assertIsNotNone(storage.wx_market_get(ms[-1]["cid"]))
        self.assertIn("Паспорт", wx.wallet_text(W1, NOW))

    def test_profile_cut_when_wallet_is_huge(self):
        ms, all_, tk = self.make_wallet()
        storage.wx_markets_add(ms, NOW)
        self.api.user[W1] = (all_, tk)
        settings.PROFILE_MAX_PAGES = 2                                        # 6 строк из 17
        d = run(wx.build_profile(W1, NOW))
        self.assertFalse(d["full"])
        self.assertGreaterEqual(d["cut"], 1)
        self.assertLess(d["markets"], 6)

    def test_targets_order(self):
        storage.wx_watch_add(W2, NOW)
        wx.profile_queue.append(W3)
        storage.wx_strat_replace([dict(wallet=W1, tf="5m", n=200, pnl=500, cost=5000, roi=10, winrate=90, t=5, days=20,
                                       good_days=90, dd=10, pnl_h1=200, pnl_h2=300, avg_cost=25, both_share=0,
                                       sold_share=0, coins="btc 200", passed=1, why="", rank=1, ts=NOW)])
        self.assertEqual(wx.profile_targets(NOW), [W3, W2, W1])
        storage.wx_prof_set(W1, {"markets": 1}, [], NOW)
        self.assertEqual(wx.profile_targets(NOW + 60), [W3, W2])
        self.assertEqual(wx.profile_targets(NOW + 13 * 3600)[-1], W1)


# ----------------------------------------------------------- наблюдение ----

class TestWatch(Base):
    def test_poll_notifies_new_entries_once(self):
        sent = []

        async def notify(text):
            sent.append(text)

        async def fake_kl(coin, t0, t1):
            return line_kl(int(t0 // 60 * 60), int((t1 - t0) // 60) + 2)
        wx._notify = notify
        storage.wx_watch_add(W1, NOW)
        storage.wx_watch_update(W1, notify=1)
        s = int(NOW // 300 * 300)
        slug = f"btc-updown-5m-{s}"
        rows = [tr(W1, "w1", 0, "BUY", 0.93, 30, int(NOW) - 20, tx="0x1", slug=slug),
                tr(W1, "w1", 0, "BUY", 0.95, 10, int(NOW) - 10, tx="0x2", slug=slug)]
        self.api.user[W1] = (rows, rows)
        with mock.patch.object(wx, "klines", fake_kl):
            run(wx.watch_poll(NOW))
            run(wx.watch_poll(NOW + 60))
        self.assertEqual(len(sent), 1)
        self.assertIn("купил Up BTC 5 мин по 0.93", sent[0])
        self.assertIn("до конца", sent[0])
        tr_rows = storage.wx_trades_for(W1, 10)
        self.assertEqual(len(tr_rows), 2)
        self.assertEqual(tr_rows[0]["role"], "taker")
        self.assertIsNotNone(tr_rows[-1]["dist_pct"])
        self.assertEqual(storage.wx_watch_list()[0]["last_ts"], int(NOW) - 10)
        wx._notify = None


# ---------------------------------------------------------------- меню ----

def labels(markup):
    return [b.text for row in markup.inline_keyboard for b in row]


def all_data(markup):
    return [b.callback_data for row in markup.inline_keyboard for b in row]


class TestMenu(Base):
    def add_strats(self, k=10):
        rows = []
        for i in range(k):
            w = "0x" + f"{i:02d}" * 20
            rows.append(dict(wallet=w, tf="5m" if i % 2 else "15m", n=200 + i, pnl=1000 - i, cost=9000, roi=11, winrate=80,
                             t=9 - i / 10, days=20, good_days=85, dd=12, pnl_h1=400, pnl_h2=600, avg_cost=40,
                             both_share=0, sold_share=5, coins="btc 200", passed=1, why="", rank=i + 1, ts=NOW))
        storage.wx_strat_replace(rows)
        return rows

    def test_main_and_pause(self):
        text, markup = run(ui.handle("m"))
        self.assertIn("Сканер кошельков", text)
        self.assertIn("⏸ Пауза", labels(markup))
        run(ui.handle("on"))
        self.assertFalse(rt.get("scan_on"))
        _, markup = run(ui.handle("m"))
        self.assertIn("▶️ Включить", labels(markup))

    def test_top_paging_and_card(self):
        rows = self.add_strats()
        text, markup = run(ui.handle("tp"))
        self.assertIn("Прошли отбор — все таймфреймы: 10", text)
        self.assertIn("▶️", labels(markup))
        self.assertIn(f"w:{rows[0]['wallet']}", all_data(markup))
        text, markup = run(ui.handle("tp:all:1:t"))
        self.assertIn("9. ", text)
        self.assertIn("◀️", labels(markup))
        text, _ = run(ui.handle("tp:15m:0:pnl"))
        self.assertIn("15 мин: 5", text)
        for d in all_data(markup):
            self.assertLessEqual(len(d.encode()), 64)
        w = rows[0]["wallet"]
        text, markup = run(ui.handle(f"w:{w}"))
        self.assertIn(w, text)
        self.assertIn("⭐ Следить", labels(markup))
        for d in all_data(markup):
            self.assertLessEqual(len(d.encode()), 64)

    def test_near_misses_when_nobody_passed(self):
        storage.wx_strat_replace([dict(wallet=W1, tf="5m", n=150, pnl=300, cost=4000, roi=7.5, winrate=70, t=2.1,
                                       days=12, good_days=70, dd=20, pnl_h1=100, pnl_h2=200, avg_cost=27,
                                       both_share=0, sold_share=0, coins="btc 150", passed=0,
                                       why="может быть везением (t 2.1)", rank=None, ts=NOW)])
        text, markup = run(ui.handle("tp"))
        self.assertIn("Пока никто", text)
        self.assertIn("1. ", text)
        self.assertIn(f"w:{W1}", all_data(markup))

    def test_watch_notify_profile_buttons(self):
        text, markup = run(ui.handle(f"wf:{W1}"))
        self.assertIn("Добавил в наблюдение", text)
        self.assertIn(W1, wx.profile_queue)
        self.assertIn("🔕 Сообщения: выкл", labels(markup))
        run(ui.handle(f"wn:{W1}"))
        self.assertEqual(storage.wx_watch_list()[0]["notify"], 1)
        text, markup = run(ui.handle("wl"))
        self.assertIn("🔔", text)
        wx.profile_queue.clear()
        wx.profile_queue.append(W2)
        run(ui.handle(f"wp:{W1}"))
        self.assertEqual(wx.profile_queue, [W1, W2])
        text, _ = run(ui.handle(f"wf:{W1}"))
        self.assertIn("Убрал", text)
        self.assertEqual(storage.wx_watch_list(), [])
        text, _ = run(ui.handle("wf:0xnotawallet"))
        self.assertIn("Сканер кошельков", text)
        settings.WATCH_MAX = 1
        run(ui.handle(f"wf:{W1}"))
        text, _ = run(ui.handle(f"wf:{W2}"))
        self.assertIn("уже 1", text)

    def test_address_in_message(self):
        text, markup = ui.handle_text(f"глянь этого: https://polymarket.com/profile/{W2.upper().replace('0X', '0x')}")
        self.assertIn(W2, text)
        self.assertIn("очередь", text)
        self.assertIn(W2, wx.profile_queue)
        text, _ = ui.handle_text("привет")
        self.assertIn("Сканер кошельков", text)

    def test_screens_render(self):
        for d in ("sc", "cr", "wl"):
            text, markup = run(ui.handle(d))
            self.assertTrue(text)
        self.assertIn("проверка на везение", run(ui.handle("cr"))[0])
        self.assertIn("Запросов к API", run(ui.handle("sc"))[0])
        self.assertIn("Сканер кошельков запущен", ui.startup_text())


# -------------------------------------------------------------- выгрузка ----

class TestExport(Base):
    def setUp(self):
        super().setUp()
        self.tmp = tempfile.mkdtemp(prefix="wx_")
        self._old_dir = settings.REPORTS_DIR
        settings.REPORTS_DIR = self.tmp

    def tearDown(self):
        settings.REPORTS_DIR = self._old_dir
        super().tearDown()

    def test_scan_zip_and_wallet_file(self):
        TestMenu.add_strats(self, 3)
        storage.wx_prof_set(W1, wx.passport([entry(i) for i in range(30)]), [entry(i) for i in range(30)], NOW)
        storage.wx_commit_batch([], [(W1, 20000, "5m", "btc", 3, 1.0, 1.0, 30.0, 2, 0.1, 3, 0, 0)], [], NOW)
        storage.wx_markets_add([mk_market("x1")], NOW)
        path = reporting.build_scan_files(NOW)[0]
        with zipfile.ZipFile(path) as z:
            names = set(z.namelist())
            self.assertTrue({"README.txt", "strategies.csv", "passports.csv", "entries.csv", "trades.csv",
                             "wallet_days.csv", "markets.csv", "watchlist.csv"} <= names)
            pp = list(csv.DictReader(io.TextIOWrapper(z.open("passports.csv"), encoding="utf-8")))
            self.assertEqual(pp[0]["wallet"], W1)
            self.assertEqual(json.loads(pp[0]["rule"])["price_lo"], 0.92)
            ent = list(csv.DictReader(io.TextIOWrapper(z.open("entries.csv"), encoding="utf-8")))
            self.assertEqual(len(ent), 30)
            st = list(csv.DictReader(io.TextIOWrapper(z.open("strategies.csv"), encoding="utf-8")))
            self.assertEqual(len(st), 3)
        self.assertIsNone(reporting.build_wallet_file(W3, NOW))
        wp = reporting.build_wallet_file(W1, NOW)
        with zipfile.ZipFile(wp) as z:
            self.assertIn("entries.csv", z.namelist())
        sent = []

        async def send(p, cap):
            sent.append((os.path.basename(p), cap))
        self.assertEqual(run(reporting.send_wallet_file(W1, send)), 1)
        self.assertEqual(run(reporting.send_scan_files(send)), 1)
        self.assertTrue(sent[1][0].startswith("wallets_"))


# --------------------------------------------------------------- миграция ----

class TestMigration(Base):
    def test_from_v72_switches_trading_off(self):
        storage.set_setting("schema", 14)
        rt.set("on", True)
        rt.set("sport_on", True)
        rt.set("live_on", True)
        msg = rt.migrate(NOW)
        self.assertIn("v8.0", msg)
        self.assertFalse(rt.get("on") or rt.get("sport_on") or rt.get("live_on") or rt.get("probe_on"))
        self.assertTrue(rt.get("scan_on"))
        self.assertEqual(storage.get_setting("schema"), 15)
        self.assertEqual(rt.migrate(NOW), "")

    def test_fresh_db(self):
        self.assertEqual(rt.migrate(NOW), "")
        self.assertEqual(storage.get_setting("schema"), 15)
        self.assertFalse(rt.get("on"))


# ----------------------------------------------------------------- циклы ----

class TestLoops(Base):
    def test_steps(self):
        sent = []

        async def notify(text):
            sent.append(text)
        wx._notify = notify
        self.assertEqual(run(wx.report_step(NOW)), 0)                      # первый раз только запоминает время
        run(wx.report_step(NOW + 4 * 3600 + 1))
        self.assertEqual(len(sent), 1)
        self.assertIn("сводка", sent[0])
        run(wx.score_step(NOW))
        self.assertEqual(wx.state["last_score"], NOW)
        run(wx.score_step(NOW + 3600))                                      # новых рынков не было — не пересчитываем
        self.assertEqual(wx.state["last_score"], NOW)
        storage.wx_markets_add([mk_market("old", start=int(NOW) - 50 * 86400)], NOW)
        run(wx.house_step(NOW))
        self.assertIsNone(storage.wx_market_get("old"))
        wx._notify = None

    def test_step_survives_errors(self):
        calls = []

        async def boom(now):
            calls.append(now)
            raise RuntimeError("сбой")

        async def go():
            with mock.patch.object(asyncio, "sleep", side_effect=[None, asyncio.CancelledError()]):
                with self.assertRaises(asyncio.CancelledError):
                    await wx._step("тест", boom, idle=1)
        run(go())
        self.assertEqual(len(calls), 1)
        self.assertIn("тест: RuntimeError: сбой", wx.state["last_error"])


if __name__ == "__main__":
    unittest.main()
