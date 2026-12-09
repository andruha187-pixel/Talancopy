"""🏟 Спорт, шаг 1 (v7.2): поток матчей → рынки идущих игр → снимки стакана, сделки, 🎯 стакан вокруг гола."""
import asyncio
import contextlib
import json
import sys
import tempfile
import types
import unittest
import zipfile
from types import SimpleNamespace
from unittest import mock

from config import settings
from src import book_stream, market_discovery, reporting, runtime_state as rt, speed, sports, storage

T0 = 1_796_700_000.0


def ev(slug="epl-ars-che-2026-12-07", live=True, ended=False, score="0-0", period="1H", elapsed="10", league="epl",
       game_id=1):
    return SimpleNamespace(topic="sports", type="sport_result",
                           payload=SimpleNamespace(game_id=game_id, slug=slug, league_abbreviation=league,
                                                   home_team="ARS", away_team="CHE", status="InProgress", live=live,
                                                   ended=ended, score=score, period=period, elapsed=elapsed))


def market(cid, vol, mtype="moneyline", delay=1, closed=False, toks=None):
    toks = toks or [cid + "_a", cid + "_b"]
    return {"conditionId": cid, "question": f"Q {cid}", "sportsMarketType": mtype, "volumeNum": vol,
            "liquidityNum": 1000.0, "clobTokenIds": json.dumps(toks), "outcomes": json.dumps(["Yes", "No"]),
            "secondsDelay": delay, "orderPriceMinTickSize": 0.01, "closed": closed, "active": True,
            "acceptingOrders": True, "enableOrderBook": True, "gameStartTime": "2026-12-07 20:00:00+00"}


EVENT = {"slug": "epl-ars-che-2026-12-07", "markets": [
    market("tot", 10_000.0, "totals"), market("ml", 50_000.0), market("spr", 20_000.0, "spreads"),
    market("old", 90_000.0, closed=True), market("tiny", 100.0)]}


def other_event(prefix):
    return {"slug": prefix, "markets": [market(prefix + "ml", 30_000.0), market(prefix + "tot", 5_000.0, "totals")]}


class Base(unittest.TestCase):
    def setUp(self):
        storage.init_db(":memory:")
        rt.reset_cache()
        sports.reset()
        book_stream._books.clear()
        self.now = T0
        sports._now = lambda: self.now
        self.fetched = []
        self.by_game = []

        async def fetch(slug):
            self.fetched.append(slug)
            return self.events.get(slug, self.event) if hasattr(self, "events") else self.event

        async def fetch_game(gid):
            self.by_game.append(gid)
            return self.game_event
        self.event = EVENT
        self.game_event = None
        self._orig = (market_discovery._fetch_event_by_slug, sports._fetch_event_by_game)
        market_discovery._fetch_event_by_slug = fetch
        sports._fetch_event_by_game = fetch_game
        self.loop = asyncio.new_event_loop()

    def tearDown(self):
        market_discovery._fetch_event_by_slug, sports._fetch_event_by_game = self._orig
        for m in list(sports.markets.values()):
            book_stream.unsubscribe(m["tokens"])
        sports.reset()
        self.loop.close()

    def drain(self):
        async def go():
            while sports._tasks:
                await asyncio.gather(*list(sports._tasks))
                await asyncio.sleep(0)
        self.loop.run_until_complete(go())

    def run_ev(self, e):
        async def go():
            sports.on_sport_event(e, self.now)
            while sports._tasks:
                await asyncio.gather(*list(sports._tasks))
                await asyncio.sleep(0)
        self.loop.run_until_complete(go())

    def rows(self, table):
        return [dict(r) for r in storage.conn().execute(f"SELECT * FROM {table}")]

    def setting(self, name, value):
        old = getattr(settings, name)
        setattr(settings, name, value)
        self.addCleanup(setattr, settings, name, old)


class TestTracking(Base):
    def test_live_game_tracks_best_markets(self):
        self.run_ev(ev())
        self.assertEqual(self.fetched, ["epl-ars-che-2026-12-07"])
        ids = [m["id"] for m in sports.markets.values()]
        self.assertEqual(ids, ["ml", "spr"])                         # «кто победит» первым, потом по объёму; 2 на матч
        self.assertEqual(len(sports.token_map), 4)
        self.assertIn("ml_a", book_stream._subscribed)
        mk = {r["id"]: r for r in self.rows("sp_markets")}
        self.assertEqual(mk["ml"]["delay_ms"], 1000.0)               # secondsDelay 1 → 1000 мс
        self.assertEqual((mk["ml"]["league"], mk["ml"]["game"]), ("epl", "epl-ars-che-2026-12-07"))

    def test_events_stored_only_on_change(self):
        self.run_ev(ev(elapsed="10"))
        self.run_ev(ev(elapsed="11"))                                # время идёт — в базу не пишем
        self.assertEqual(len(self.rows("sp_events")), 1)
        self.run_ev(ev(score="1-0", elapsed="12"))                   # гол
        self.assertEqual(len(self.rows("sp_events")), 2)
        self.assertEqual(len(sports._scores), 1)
        self.assertEqual(len(self.fetched), 1)                       # рынки ищем один раз

    def test_ended_game_is_dropped(self):
        self.run_ev(ev())
        self.run_ev(ev(ended=True, live=False))
        self.assertEqual(sports.markets, {})
        self.assertNotIn("ml_a", book_stream._subscribed)

    def test_not_found_waits_before_retry(self):
        self.event = None
        self.run_ev(ev(slug="nba-x", league="nba"))
        self.assertIn("nba-x", sports.not_found)
        self.now += 60
        self.run_ev(ev(slug="nba-x", score="2-0", league="nba"))
        self.assertEqual(self.fetched, ["nba-x"])                    # 5 мин не ищем снова
        self.now += 300
        self.run_ev(ev(slug="nba-x", score="4-0", league="nba"))
        self.assertEqual(self.fetched, ["nba-x", "nba-x"])

    def test_market_cap_and_off_switch(self):
        self.setting("SPORT_MAX_MARKETS", 2)
        self.run_ev(ev())
        self.assertEqual(len(sports.markets), 2)
        self.run_ev(ev(slug="other", league="nba"))                  # места нет — не ищем
        self.assertEqual(self.fetched, ["epl-ars-che-2026-12-07"])
        sports.reset()
        rt.set("sport_on", False)
        self.run_ev(ev(slug="third", league="nhl"))
        self.assertEqual(self.fetched, ["epl-ars-che-2026-12-07"])

    def test_league_cap_leaves_room_for_other_leagues(self):
        self.setting("SPORT_PER_LEAGUE", 1)
        self.events = {"g1": other_event("g1"), "g2": other_event("g2"), "g3": other_event("g3")}
        self.run_ev(ev(slug="g1", league="EPL"))
        self.run_ev(ev(slug="g2", league="epl"))                     # вторая игра той же лиги — пропускаем
        self.run_ev(ev(slug="g3", league="nba"))
        self.assertEqual(self.fetched, ["g1", "g3"])
        self.assertEqual(sorted({m["league"] for m in sports.markets.values()}), ["epl", "nba"])

    def test_raw_socket_dict_event(self):
        """Прямой сокет присылает словарь в camelCase без обёртки payload."""
        self.run_ev({"gameId": 5, "slug": "epl-ars-che-2026-12-07", "leagueAbbreviation": "EPL", "homeTeam": "ARS",
                     "awayTeam": "CHE", "status": "InProgress", "live": True, "ended": False, "score": "0-0",
                     "period": "1H", "elapsed": "3"})
        g = sports.games["epl-ars-che-2026-12-07"]
        self.assertEqual((g["league"], g["home"], g["gid"]), ("epl", "ARS", "5"))
        self.assertEqual(len(sports.markets), 2)

    def test_falls_back_to_game_id(self):
        self.event = None                                            # по слагу Gamma не нашла
        self.game_event = EVENT
        self.run_ev(ev(game_id=77))
        self.assertEqual(self.by_game, ["77"])
        self.assertEqual(len(sports.markets), 2)
        self.assertEqual(sports.counters["by_id"], 1)

    def test_no_slug_uses_game_id_key(self):
        self.game_event = EVENT
        self.run_ev(ev(slug=None, game_id=88))
        self.assertIn("id88", sports.games)
        self.assertEqual((self.fetched, self.by_game), ([], ["88"]))
        self.assertEqual({m["game"] for m in sports.markets.values()}, {"id88"})

    def test_game_ended_while_searching(self):
        async def fetch(slug):
            sports.games[slug]["ended"] = True                       # пока искали — матч закончился
            return EVENT
        market_discovery._fetch_event_by_slug = fetch
        self.run_ev(ev())
        self.assertEqual(sports.markets, {})
        self.assertEqual(sports._pending, {})

    def test_sport_tokens_do_not_disturb_crypto_feed(self):
        """Сторож общего сокета не рвёт его из-за рынков матчей; в 📶 замер потока они не попадают."""
        self.run_ev(ev())
        missing = book_stream._missing_books(book_stream.now_ms() + 120_000)
        self.assertFalse({"ml_a", "ml_b", "spr_a"} & set(missing))
        self.assertIn("ml_a", speed.foreign)
        n = len(speed._pm_lag)
        speed.on_pm_book("ml_a", 1_000_100, 1_000_000)
        speed.on_pm_trade("ml_b", 0.5, 1.0, "BUY", 1_000_000, 1_000_100)
        self.assertEqual(len(speed._pm_lag), n)
        self.run_ev(ev(ended=True, live=False))
        self.assertNotIn("ml_a", speed.foreign)


class TestSnapshots(Base):
    def setUp(self):
        super().setUp()
        self.run_ev(ev())
        self.book("ml_a", {0.48: 100}, {0.50: 80})
        self.book("ml_b", {0.50: 80}, {0.52: 100})

    def book(self, tok, bids, asks):
        book_stream._books[tok] = {"bids": dict(bids), "asks": dict(asks), "received_ms": int(self.now * 1000) - 40,
                                   "tick_size": 0.01}

    def test_snapshot_and_trades(self):
        sports.on_trade("ml_a", 0.50, 12.0, "BUY", 123, int(self.now * 1000))
        sports.on_trade("unknown", 0.5, 1.0, "SELL", 1, int(self.now * 1000))       # чужой токен — мимо
        n = sports.snapshot(self.now)
        self.assertEqual(n, 1)                                       # стаканы есть только у «кто победит»
        s = self.rows("sp_snap")[0]
        self.assertEqual((s["mid"], s["bid_a"], s["ask_a"], s["bid_b"], s["ask_b"]), ("ml", 0.48, 0.50, 0.50, 0.52))
        self.assertEqual((s["bsz_a"], s["asz_a"]), (100.0, 80.0))
        self.assertAlmostEqual(s["age_ms"], 40.0)
        t = self.rows("sp_trades")
        self.assertEqual(len(t), 1)
        self.assertEqual((t[0]["mid"], t[0]["outcome"], t[0]["price"], t[0]["size"]), ("ml", 0, 0.5, 12.0))

    def test_same_snapshot_written_once_a_minute(self):
        self.assertEqual(sports.snapshot(self.now), 1)
        self.assertEqual(sports.snapshot(self.now + 5), 0)           # ничего не поменялось
        self.assertEqual(sports.snapshot(self.now + 65), 1)          # но раз в минуту — всё равно
        self.book("ml_a", {0.49: 100}, {0.50: 80})
        self.assertEqual(sports.snapshot(self.now + 70), 1)
        self.assertEqual(len(self.rows("sp_snap")), 3)
        self.assertEqual(len(sports._spreads["ml"]), 4)              # для сводки — каждый снимок

    def test_summary_text(self):
        for i in range(10):
            sports.snapshot(self.now + i * 5)
        sports.on_trade("ml_b", 0.5, 3.0, "SELL", 1, int(self.now * 1000))
        txt = sports.text(self.now + 60)
        self.assertIn("EPL: рынков 2, задержка 1 с, спред медиана 2.0¢, ≥2¢ — 100% времени, сделок за час 1", txt)
        self.assertIn("есть у 2 из 2 рынков", txt)
        self.assertIn("Идут по лигам: EPL 1", txt)

    def test_book_around_score_change(self):
        """🎯 Минута стакана до смены счёта — из памяти, полторы после — каждое изменение; потом снова только в память."""
        t = self.now
        steps = [(-100, {0.47: 10}), (-30, {0.48: 100}), (-10, {0.49: 50})]
        for dt, bids in steps:
            self.book("ml_a", bids, {0.50: 80})
            sports.on_book("ml_a", int((t + dt) * 1000), 1)
        sports.on_book("ml_b", int((t - 5) * 1000), 1)              # первый исход не поменялся — не пишем
        self.assertEqual(sports._tick_buf, [])
        self.run_ev(ev(score="1-0", elapsed="20"))                   # гол
        self.assertEqual([r[0] for r in sports._tick_buf], [t - 30, t - 10])     # что было за минуту до гола
        self.assertEqual(sports.counters["bursts"], 1)
        self.book("ml_a", {0.30: 5}, {0.33: 7})
        sports.on_book("ml_a", int((t + 20) * 1000), 2)             # после гола — сразу в запись
        self.book("ml_a", {0.31: 5}, {0.33: 7})
        sports.on_book("ml_a", int((t + 200) * 1000), 3)            # полторы минуты прошли — снова в память
        sports.snapshot(t + 200)
        rows = self.rows("sp_ticks")
        self.assertEqual([(r["ts"], r["bid"], r["ask"]) for r in rows],
                         [(t - 30, 0.48, 0.50), (t - 10, 0.49, 0.50), (t + 20, 0.30, 0.33)])
        self.assertEqual(sports.counters["ticks"], 3)
        self.assertEqual(len(sports._ring["ml"]), 1)

    def test_score_bursts_are_rationed_per_game(self):
        """🎯 В баскетболе счёт меняется каждые полминуты — новая запись по матчу не чаще раза в 5 минут."""
        t = self.now
        self.run_ev(ev(score="1-0"))
        self.assertEqual(sports.counters["bursts"], 1)
        self.now = t + 30
        self.run_ev(ev(score="2-0"))                                 # идёт запись — продолжаем её, новую не начинаем
        self.assertEqual(sports.counters["bursts"], 1)
        self.now = t + 200
        self.run_ev(ev(score="3-0"))                                 # запись кончилась, но 5 минут не прошло
        self.assertEqual(sports.counters["bursts"], 1)
        self.now = t + 400
        self.run_ev(ev(score="4-0"))
        self.assertEqual(sports.counters["bursts"], 2)
        self.assertEqual(len(self.rows("sp_events")), 5)             # сами голы записаны все

    def test_ring_keeps_last_minute_only(self):
        t = self.now
        for i in range(10):
            self.book("ml_a", {round(0.40 + i / 100, 2): 10}, {0.60: 10})
            sports.on_book("ml_a", int((t + i * 20) * 1000), 1)
        self.assertEqual([r[0] for r in sports._ring["ml"]], [t + 120, t + 140, t + 160, t + 180])

    def test_export_has_sport_tables(self):
        self.setting("REPORTS_DIR", tempfile.mkdtemp(prefix="sp_rep_"))
        sports.snapshot(self.now)
        z = zipfile.ZipFile(reporting.build_files(self.now + 10)[0])
        names = z.namelist()
        for n in ("sp_markets.csv", "sp_snap.csv", "sp_trades.csv", "sp_events.csv", "sp_ticks.csv"):
            self.assertIn(n, names)
        self.assertIn("ml,0.48,0.5,0.5,0.52", z.read("sp_snap.csv").decode())

    def test_migration_13_to_14(self):
        rt.set("probe_on", True)
        storage.set_setting("schema", 13)
        msg = rt._migrate_v7(self.now)
        self.assertIn("v7.2", msg)
        self.assertIn("🏟", msg)
        self.assertFalse(rt.get("probe_on"))                         # 🧪 пробы выключены
        self.assertEqual(rt._migrate_v7(self.now), "")


class FakeWS:
    def __init__(self, msgs):
        self.msgs, self.sent = list(msgs), []

    async def recv(self):
        if not self.msgs:
            raise ConnectionError("closed")
        return self.msgs.pop(0)

    async def send(self, m):
        self.sent.append(m)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class TestStreams(Base):
    def test_raw_items(self):
        self.assertEqual(sports._raw_items("ping"), ["ping"])
        self.assertEqual(sports._raw_items(b'{"slug": "a"}'), [{"slug": "a"}])
        self.assertEqual(sports._raw_items('[{"slug": "a"}, 5, {"slug": "b"}]'), [{"slug": "a"}, {"slug": "b"}])
        self.assertEqual(sports._raw_items("garbage"), [])
        self.assertEqual(sports._raw_items(""), [])

    def test_raw_socket_answers_ping_and_reads_games(self):
        live = {"gameId": 1, "slug": "epl-ars-che-2026-12-07", "leagueAbbreviation": "epl", "status": "InProgress",
                "live": True, "ended": False, "score": "0-0", "period": "1H"}
        nba = dict(live, gameId=2, slug="nba-lal-bos", leagueAbbreviation="nba", live=False)
        ws = FakeWS(["ping", json.dumps(live), "oops", json.dumps([nba, dict(nba, gameId=3, slug="nhl-x")])])
        calls = {}

        def connect(url, **kw):
            calls.update(url=url, **kw)
            return ws
        with mock.patch.object(sports.websockets, "connect", connect):
            with self.assertRaises(ConnectionError):
                self.loop.run_until_complete(sports._stream_raw())
        self.drain()
        self.assertEqual(ws.sent, ["pong"])
        self.assertEqual(calls["url"], "wss://sports-api.polymarket.com/ws")
        self.assertIsNone(calls["ping_interval"])                    # сердцебиение — текстом от сервера
        self.assertEqual(set(sports.games), {"epl-ars-che-2026-12-07", "nba-lal-bos", "nhl-x"})
        self.assertEqual(sports.stream["via"], "WS")
        self.assertEqual(len(sports.markets), 2)                     # рынки — только у идущего матча

    def fake_sdk(self, handle, mgr=None):
        client = SimpleNamespace(closed=False, _sports_manager=mgr)

        async def subscribe(spec):
            client.spec = spec
            return handle

        async def close():
            client.closed = True
        client.subscribe, client.close = subscribe, close
        pm = types.ModuleType("polymarket")
        pm.AsyncPublicClient = lambda: client
        st = types.ModuleType("polymarket.streams")
        st.SportsSpec = lambda: "sports-spec"
        pm.streams = st
        return client, {"polymarket": pm, "polymarket.streams": st}

    def test_sdk_stream_reads_events(self):
        class Handle:
            def __init__(self, evs):
                self.evs, self.closed = list(evs), False

            async def __anext__(self):
                if not self.evs:
                    raise StopAsyncIteration
                return self.evs.pop(0)

            async def close(self):
                self.closed = True
        h = Handle([ev(), ev(slug="nba-a", league="nba", live=False)])
        client, mods = self.fake_sdk(h)
        with mock.patch.dict(sys.modules, mods):
            self.loop.run_until_complete(sports._stream_sdk())
        self.drain()
        self.assertEqual(client.spec, "sports-spec")
        self.assertTrue(h.closed and client.closed)
        self.assertEqual(sports.stream["via"], "SDK")
        self.assertEqual(set(sports.games), {"epl-ars-che-2026-12-07", "nba-a"})

    def test_sdk_dead_socket_is_detected(self):
        class Silent:
            async def __anext__(self):
                await asyncio.sleep(3600)

            async def close(self):
                pass
        client, mods = self.fake_sdk(Silent(), mgr=SimpleNamespace(is_open=False))
        with mock.patch.dict(sys.modules, mods), mock.patch.object(sports, "IDLE_SEC", 0.01):
            with self.assertRaises(ConnectionError):
                self.loop.run_until_complete(sports._stream_sdk())
        self.assertTrue(client.closed)

    def test_sdk_quiet_but_alive_keeps_waiting(self):
        class Quiet:
            def __init__(self):
                self.n = 0

            async def __anext__(self):
                self.n += 1
                if self.n > 4:
                    raise StopAsyncIteration
                await asyncio.sleep(3600)

            async def close(self):
                pass
        _client, mods = self.fake_sdk(Quiet(), mgr=SimpleNamespace(is_open=True))
        with mock.patch.dict(sys.modules, mods), mock.patch.object(sports, "IDLE_SEC", 0.01):
            self.loop.run_until_complete(sports._stream_sdk())       # тишина без матчей — не обрыв

    def test_old_sdk_switches_to_socket(self):
        with mock.patch.dict(sys.modules, {"polymarket": None}):
            with self.assertRaises(ImportError):
                self.loop.run_until_complete(sports._stream_sdk())
        self.assertFalse(sports._sdk["ok"])
        self.assertEqual(sports._next_via("sdk", None), "ws")

    def test_stream_forever_falls_back_and_recovers(self):
        """SDK без потока спорта → прямой сокет; обрыв сокета → переподключение; выключили сбор — тишина."""
        calls = []

        async def raw():
            calls.append("ws")
            sports.stream.update(state="✅", via="WS")
            sports.on_sport_event(ev(), self.now)
            if len(calls) == 1:
                raise ConnectionError("обрыв")
            rt.set("sport_on", False)

        async def go():
            task = asyncio.ensure_future(sports.stream_forever())
            for _ in range(200):
                await asyncio.sleep(0)
                if len(calls) >= 2 and not rt.get("sport_on"):
                    break
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        with mock.patch.dict(sys.modules, {"polymarket": None}), mock.patch.object(sports, "_stream_raw", raw), \
                mock.patch.multiple(sports, WAIT_ERR_SEC=0, WAIT_OK_SEC=0, WAIT_OFF_SEC=0):
            self.loop.run_until_complete(go())
        self.drain()
        self.assertEqual(calls, ["ws", "ws"])                        # SDK не поднялся — дальше только сокет
        self.assertFalse(sports._sdk["ok"])
        self.assertIn("epl-ars-che-2026-12-07", sports.games)

    def test_next_via_alternates(self):
        self.assertEqual(sports._next_via("sdk", None), "sdk")
        self.assertEqual(sports._next_via("sdk", ConnectionError()), "ws")
        self.assertEqual(sports._next_via("ws", ConnectionError()), "sdk")


if __name__ == "__main__":
    unittest.main()
