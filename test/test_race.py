"""🏁 Гонка потоков: кто раньше приносит рывок BTC (только замер)."""
import json
import time
import unittest
from unittest import mock

from config import settings
from src import atr_feed, book_stream, maker, race, runtime_state as rt, storage

T0 = 1_796_000_000.0


class RaceBase(unittest.TestCase):
    def setUp(self):
        storage.init_db(":memory:")
        rt.reset_cache()
        maker.reset()
        race.reset()
        atr_feed.reset()
        book_stream._books.clear()
        rt.set("live_variant", "J")
        atr_feed.put("btc", 80.0, T0)                    # малый порог: 0.05 × 80 = $4, большой: 0.15 × 80 = $12
        self._now = mock.patch.object(race, "_now", lambda: self.now)
        self._now.start()
        self.now = T0

    def tearDown(self):
        self._now.stop()

    def rows(self):
        cols, rows = storage.table_rows("mk_race")
        return [dict(zip(cols, r)) for r in rows]


class TestEpisodes(RaceBase):
    def feed(self, f, t, p, ev=None):
        self.now = T0 + t
        race.on_price(f, T0 + t, p, ev)

    def test_who_brings_the_jump_first(self):
        for f in ("spot", "fut", "cb"):
            self.feed(f, 0.0, 100_000.0)
        self.feed("pm", 0.0, 0.50)
        self.feed("fut", 1.000, 100_013.0)                 # фьючерсы — первыми (+$13 за секунду)
        self.feed("cb", 1.020, 100_013.0)
        self.feed("spot", 1.040, 100_013.0)                # спот (по нему ⚡) — на 40 мс позже фьючерсов
        self.feed("pm", 1.100, 0.54)                       # стакан Polymarket — на 60 мс позже спота
        race.close_old(T0 + 3.0)
        s = race.summary("big", now=T0 + 3.0)
        self.assertEqual(s["n"], 1)
        self.assertEqual(s["feeds"]["fut"]["first"], 1)
        self.assertAlmostEqual(s["feeds"]["fut"]["lead_med"], 40.0, places=3)
        self.assertAlmostEqual(s["feeds"]["cb"]["lead_med"], 20.0, places=3)
        self.assertAlmostEqual(s["feeds"]["pm"]["lead_med"], -60.0, places=3)
        rows = self.rows()
        self.assertEqual({r["tier"] for r in rows}, {"small", "big"})
        big = [r for r in rows if r["tier"] == "big"][0]
        self.assertEqual((big["first"], big["dir"], big["fut"], big["spot"], big["spot_bt"]), ("fut", 1, 0.0, 40.0, None))
        t = race.text(T0 + 3.0)
        self.assertIn("фьючерсы Binance, сделки: первым в 100%, раньше спота на 40 мс", t)
        self.assertIn("стакан Polymarket BTC 5m: первым в 0%, позже спота на 60 мс", t)
        self.assertIn("спот Binance, сделки (по ним ⚡): первым в 0%, это нынешний сигнал ⚡", t)

    def test_small_move_counts_only_for_small_tier_and_sustained_move_is_one_episode(self):
        self.feed("spot", 0.0, 100_000.0)
        self.feed("spot", 1.0, 100_005.0)                  # +$5: малый порог ($4), но не большой ($12)
        for i in range(1, 20):                             # рывок тянется ещё 2 с — это тот же эпизод
            self.feed("spot", 1.0 + i * 0.1, 100_005.0 + i)
        race.close_old(T0 + 10.0)
        rows = self.rows()
        self.assertEqual([(r["tier"], r["first"]) for r in rows if r["tier"] == "small"], [("small", "spot")])
        self.assertEqual(len([r for r in rows if r["tier"] == "small"]), 1)

    def test_directions_are_separate_and_no_atr_no_btc_jumps(self):
        self.feed("fut", 0.0, 100_000.0)
        self.feed("fut", 1.0, 99_980.0)                    # вниз на $20
        race.close_old(T0 + 5.0)
        self.assertEqual({(r["tier"], r["dir"]) for r in self.rows()}, {("small", -1), ("big", -1)})
        atr_feed.reset()
        race.reset()
        self.feed("fut", 10.0, 100_000.0)
        self.feed("fut", 11.0, 100_100.0)                  # нет ATR — порога нет, рывков нет
        race.close_old(T0 + 20.0)
        self.assertEqual(race.summary("big", now=T0 + 20.0)["n"], 0)


class TestParsers(RaceBase):
    def setUp(self):
        super().setUp()
        self.got = []
        self._on = mock.patch.object(race, "on_price", lambda f, t, p, ev=None: self.got.append((f, t, p, ev)))
        self._on.start()

    def tearDown(self):
        self._on.stop()
        super().tearDown()

    def test_binance_futures_trade_and_best_price(self):
        race.handle_binance(json.dumps({"stream": "btcusdt@aggTrade", "data": {
            "e": "aggTrade", "E": 1796000000123, "a": 5, "s": "BTCUSDT", "p": "100010.5", "q": "0.1",
            "T": 1796000000120, "m": True}}), "fut", "fut_bt", now=T0)
        race.handle_binance(json.dumps({"stream": "btcusdt@bookTicker", "data": {
            "e": "bookTicker", "u": 1, "s": "BTCUSDT", "b": "100010.0", "B": "2", "a": "100010.2", "A": "1",
            "T": 1796000000130, "E": 1796000000131}}), "fut", "fut_bt", now=T0)
        race.handle_binance(json.dumps({"stream": "btcusdt@bookTicker", "data": {
            "u": 7, "s": "BTCUSDT", "b": "100009.0", "B": "1", "a": "100009.2", "A": "3"}}), "spot", "spot_bt", now=T0)
        race.handle_binance("не json", "fut", "fut_bt", now=T0)
        self.assertEqual(self.got[0], ("fut", T0, 100010.5, 1796000000123.0))
        self.assertEqual(self.got[1][:2], ("fut_bt", T0))
        self.assertAlmostEqual(self.got[1][2], 100010.1)
        self.assertEqual(self.got[1][3], 1796000000131.0)
        self.assertEqual(self.got[2][0], "spot_bt")
        self.assertAlmostEqual(self.got[2][2], 100009.1)
        self.assertIsNone(self.got[2][3])
        self.assertEqual(len(self.got), 3)

    def test_coinbase_exchange_and_advanced_trade(self):
        race.handle_coinbase(json.dumps({"type": "subscriptions", "channels": []}), now=T0)
        race.handle_coinbase(json.dumps({"type": "match", "trade_id": 1, "side": "sell", "size": "0.01",
                                         "price": "100020.01", "product_id": "BTC-USD",
                                         "time": "2026-12-07T11:00:00.123456Z"}), now=T0)
        race.handle_coinbase(json.dumps({"channel": "market_trades", "events": [{"type": "update", "trades": [
            {"trade_id": "9", "product_id": "BTC-USD", "price": "100021", "size": "0.1", "side": "BUY",
             "time": "2026-12-07T11:00:00.223456789Z"}]}]}), now=T0)
        self.assertEqual([g[0] for g in self.got], ["cb", "cb"])
        self.assertEqual(self.got[0][2], 100020.01)
        self.assertAlmostEqual(self.got[1][3] - self.got[0][3], 100.0, places=3)   # 9 знаков дроби — до мкс
        with self.assertRaises(race.FeedError):
            race.handle_coinbase(json.dumps({"type": "error", "message": "Failed to subscribe", "reason": "auth"}))

    def test_iso_parse(self):
        self.assertAlmostEqual(race.iso_ms("1970-01-01T00:00:01.5Z"), 1500.0)
        self.assertAlmostEqual(race.iso_ms("1970-01-01T00:00:01+00:00"), 1000.0)
        self.assertIsNone(race.iso_ms("вчера"))


class TestPolymarketBook(RaceBase):
    def test_up_mid_from_both_tokens_and_reset_on_new_window(self):
        start = int(T0) // 300 * 300
        self.now = start + 10.0
        w = maker.Win(asset="btc", tf="5m", start=start, end=start + 300, slug="s", tokens={"Up": "U", "Down": "D"})
        maker._wins[("btc", "5m", start)] = w
        got = []
        with mock.patch.object(race, "on_price", lambda f, t, p, ev=None: got.append((f, round(p, 4)))):
            book_stream._books["U"] = {"bids": {0.50: 10}, "asks": {0.52: 10}, "received_ms": 0}
            book_stream._books["D"] = {"bids": {0.46: 10}, "asks": {0.48: 10}, "received_ms": 0}
            race.on_pm_book("U", self.now * 1000, None)
            race.on_pm_book("D", self.now * 1000, None)        # Down 0.47 → Up 0.53
            race.on_pm_book("X", self.now * 1000, None)        # чужой токен — мимо
        self.assertEqual(got, [("pm", 0.51), ("pm", 0.53)])
        race.on_price("pm", self.now, 0.51)
        self.assertTrue(race._hist["pm"])
        self.now = start + 300.5                               # новое окно: прежний путь цены забываем
        w2 = maker.Win(asset="btc", tf="5m", start=start + 300, end=start + 600, slug="s2",
                       tokens={"Up": "U2", "Down": "D2"})
        maker._wins[("btc", "5m", start + 300)] = w2
        book_stream._books["U2"] = {"bids": {0.49: 10}, "asks": {0.51: 10}, "received_ms": 0}
        race.on_pm_book("U2", self.now * 1000, None)
        self.assertEqual([p for _, p in race._hist["pm"]], [0.5])


class TestFuturesAndJumpFills(RaceBase):
    def test_futures_trades_on_market_path_best_price_on_public(self):
        import asyncio
        calls = []

        async def fake_loop(feeds, url, on_raw, subscribe=None):
            calls.append((feeds, url))

        async def fake_cb():
            calls.append((("cb",), "coinbase"))
        with mock.patch.object(race, "_ws_loop", fake_loop), mock.patch.object(race, "_coinbase_loop", fake_cb), \
                mock.patch.object(race, "load_recent", lambda *a, **k: None):
            asyncio.run(race.run_forever())
        urls = dict((f[0], u) for f, u in calls)
        self.assertEqual(urls["fut"], "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade")
        self.assertEqual(urls["fut_bt"], "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker")
        self.assertIn("spot_bt", urls)

    def test_jump_fills_counts_fills_on_jumps_against_side(self):
        race._done.append({"tier": "small", "dir": -1, "t0": T0, "last": T0, "t": {"spot": T0 + 0.05}, "first": "spot"})
        storage.fill_insert(ts=T0 + 0.4, variant="J", asset="btc", tf="5m", start_ts=int(T0) // 300 * 300,
                            side="Up", price=0.6, shares=5, usd=3, t_left=100, how="насквозь", mark30=-0.05)
        storage.fill_insert(ts=T0 + 0.4, variant="J", asset="btc", tf="5m", start_ts=int(T0) // 300 * 300,
                            side="Down", price=0.4, shares=5, usd=2, t_left=100, how="очередь", mark30=0.02)
        storage.fill_insert(ts=T0 + 9.0, variant="A", asset="btc", tf="5m", start_ts=int(T0) // 300 * 300,
                            side="Up", price=0.6, shares=5, usd=3, t_left=90, how="очередь", mark30=0.01)
        n, res = race.jump_fills(now=T0 + 60)
        self.assertEqual(n, 1)
        self.assertEqual((res["J"]["hit"], res["J"]["n"]), (1, 2))       # Up на рывке вниз — да, Down — нет
        self.assertEqual((res["A"]["hit"], res["A"]["n"]), (0, 1))       # через 9 с — уже не рывок
        t = race.jump_fills_text(now=T0 + 60)
        self.assertIn("J 1 из 2, через 30 с -5.0¢", t)
        self.assertIn("A 0 из 1", t)

    def test_recent_episodes_loaded_from_db(self):
        storage.race_episode(T0, "big", 1, "cb", {"cb": 0.0, "spot": 3.0}, 0.2)
        race.reset()
        race.load_recent(now=T0 + 60)
        self.assertEqual(race.summary("big", now=T0 + 60)["n"], 1)
        self.assertAlmostEqual(race.summary("big", now=T0 + 60)["feeds"]["cb"]["lead_med"], 3.0, places=3)


class TestHealthAndExport(RaceBase):
    def test_health_and_text_without_jumps(self):
        race.status["fut"].update(msgs=5, last=self.now, connected=True)
        race.status["cb"].update(err="ConnectionClosed: 1006")
        for _ in range(25):
            race._lag["fut"].append(120.0)
        t = race.text(self.now)
        self.assertIn("рывков пока не было", t)
        self.assertIn("фьючерсы Binance, сделки ✅, опаздывает ~120 мс", t)
        self.assertIn("Coinbase, сделки ❌ ConnectionClosed", t)

    def test_export_has_race(self):
        import tempfile
        import zipfile
        from src import reporting
        settings.REPORTS_DIR = tempfile.mkdtemp(prefix="mk_race_")
        storage.race_episode(T0, "big", 1, "fut", {"fut": 0.0, "spot": 40.0}, 0.5)
        p = reporting.build_files(T0 + 10)[0]
        data = zipfile.ZipFile(p).read("race.csv").decode()
        self.assertIn("first", data.splitlines()[0])
        self.assertIn("fut", data.splitlines()[1])


if __name__ == "__main__":
    unittest.main()
