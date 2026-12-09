"""💰 Реальные заявки: на поддельной бирже — постановка «только мейкер», исполнение по size_matched, перестановка
с исполнением до снятия, отказы биржи, конец окна, стоп по убытку, пульс, погашение выигрыша, меню."""
import asyncio
import unittest
from types import SimpleNamespace

from config import settings
from src import (atr_feed, binance_ws, book_stream, live, maker, market_discovery, pm_client, runtime_state as rt, speed,
                 storage)

S = 1_796_000_100 // 900 * 900
UP, DN = "tok_up", "tok_dn"


def mirror(now, bids_up, asks_up):
    def book(token, bids, asks):
        book_stream._books[token] = {"bids": dict(bids), "asks": dict(asks), "received_ms": int(now * 1000),
                                     "tick_size": 0.01}
    book(UP, bids_up, asks_up)
    book(DN, {round(1 - p, 2): s for p, s in asks_up.items()}, {round(1 - p, 2): s for p, s in bids_up.items()})


def exchange_book(now, fake, bids_up, asks_up):
    """Стакан, как его показывает биржа: чужие уровни (со стороны Up) + наши живые заявки. Наша покупка Down
    по p — в стакане Up это продажа по 1 − p (стаканы — зеркала)."""
    bu, au = dict(bids_up), dict(asks_up)
    for o in fake.orders.values():
        if o["status"] != "LIVE":
            continue
        q = o["size"] - o["matched"]
        if o["token"] == UP:
            bu[o["price"]] = bu.get(o["price"], 0) + q
        else:
            p = round(1 - o["price"], 2)
            au[p] = au.get(p, 0) + q
    mirror(now, bu, au)


class HeartbeatMismatch(Exception):
    def __init__(self, hid):
        super().__init__("Invalid Heartbeat ID")
        self.heartbeat_id = hid


class NotFound(Exception):
    def __init__(self, oid):
        super().__init__(f"Order {oid} not found")
        self.status = 404


class FakeClient:
    def __init__(self):
        self.orders, self.n = {}, 0
        self.placed, self.cancelled, self.cleaned, self.hb, self.redeemed = [], [], [], [], []
        self.reject = None
        self.balance = 120.0
        self.hb_fail = None
        self.calls = []
        self.raise_cross = False
        self.unknown = set()            # номера, которые биржа «не знает»
        self.gate_place = None          # asyncio.Event: постановка ждёт его
        self.gate_get = None            # asyncio.Event: сверка ждёт его
        self.user_q = None              # поток биржи о наших заявках и сделках
        self.sub_error = None

    async def subscribe(self, spec):
        if self.sub_error:
            raise self.sub_error
        q = self.user_q = asyncio.Queue()

        class Handle:
            def __aiter__(self_):
                return self_

            async def __anext__(self_):
                ev = await q.get()
                if ev is None:
                    raise StopAsyncIteration
                return ev

            async def close(self_):
                pass
        return Handle()

    async def place_limit_order(self, *, token_id, price, size, side, post_only):
        assert post_only is True and side == "BUY"
        self.calls.append("place")
        if self.gate_place is not None:
            await self.gate_place.wait()
        if self.raise_cross:
            raise RuntimeError("invalid post-only order: order crosses book")
        if self.reject:
            return SimpleNamespace(ok=False, code=self.reject, message="нет")
        self.n += 1
        oid = f"o{self.n}"
        self.orders[oid] = dict(token=token_id, price=float(price), size=float(size), matched=0.0, status="LIVE")
        self.placed.append((token_id, float(price), float(size)))
        return SimpleNamespace(ok=True, order_id=oid, status="live")

    async def get_order(self, *, order_id):
        self.calls.append("get")
        if self.gate_get is not None:
            await self.gate_get.wait()
        if order_id in self.unknown:
            raise NotFound(order_id)
        o = self.orders[order_id]
        return SimpleNamespace(size_matched=o["matched"], status=o["status"])

    async def cancel_order(self, *, order_id):
        self.calls.append("cancel")
        if order_id in self.unknown:
            raise NotFound(order_id)
        if self.orders[order_id]["status"] == "LIVE":
            self.orders[order_id]["status"] = "CANCELED"
        self.cancelled.append(order_id)

    async def cancel_market_orders(self, *, asset_id):
        self.cleaned.append(asset_id)

    async def send_order_heartbeat(self, *, heartbeat_id=""):
        self.hb.append(heartbeat_id)
        if self.hb_fail:
            hid, self.hb_fail = self.hb_fail, None
            raise HeartbeatMismatch(hid)
        return SimpleNamespace(heartbeat_id=f"h{len(self.hb)}")

    async def redeem_positions(self, *, condition_id):
        self.redeemed.append(condition_id)

        async def wait():
            return True
        return SimpleNamespace(wait=wait)

    async def get_balance_allowance(self, **_kw):
        return {"balance": str(int(self.balance * 1_000_000))}

    # 🔫 снайпер: FAK «купить на amount $ не дороже max_price» — как биржа: продажа в стакане дороже лимита — мимо
    async def place_market_order(self, *, token_id, side, amount, max_price, order_type):
        assert side == "BUY" and order_type == "FAK"
        self.calls.append("market")
        if not hasattr(self, "market"):
            self.market = []
        self.market.append((token_id, amount, max_price))
        if getattr(self, "gate_market", None) is not None:
            await self.gate_market.wait()
        r = getattr(self, "market_resp", None)
        if r is not None:
            return r(token_id, amount, max_price) if callable(r) else r
        ask = book_stream.top_of_book(token_id)[2]
        if ask is None or float(max_price) < ask - 1e-9:
            return SimpleNamespace(ok=False, code="fak_not_filled", message="no orders found to match with FAK order")
        self.n += 1
        sh = float(amount) / ask
        return SimpleNamespace(ok=True, order_id=f"m{self.n}", status="matched", making_amount=float(amount),
                               taking_amount=round(sh, 4))

    # v7.1: подпись и отправка отдельно (так меряем, сколько уходит на подпись, а сколько — на биржу)
    async def create_market_order(self, *, token_id, side, amount, max_price, order_type):
        self.calls.append("create")
        return SimpleNamespace(token_id=token_id, side=side, amount=amount, max_price=max_price, order_type=order_type)

    async def post_order(self, signed):
        self.calls.append("post")
        return await self.place_market_order(token_id=signed.token_id, side=signed.side, amount=signed.amount,
                                             max_price=signed.max_price, order_type=signed.order_type)

    async def create_limit_order(self, *, token_id, price, size, side):
        if not hasattr(self, "signed"):
            self.signed = []
        self.signed.append(token_id)
        return SimpleNamespace(signed=True)


class LiveBase(unittest.TestCase):
    def setUp(self):
        storage.init_db(":memory:")
        rt.reset_cache()
        maker.reset()
        live.reset()
        book_stream._books.clear()
        self.now = S + 100.0
        maker._now = lambda: self.now
        live._now = lambda: self.now
        settings.POLY_PRIVATE_KEY = "0xkey"
        settings.LIVE_REQUOTE_SEC = 2.0
        settings.LIVE_POLL_SEC = 1.0
        settings.MAKER_LATENCY_SEC = 0.3
        self.fake = FakeClient()
        pm_client.set_client(self.fake)
        self.said = []

        async def say(t):
            self.said.append(t)
        live.set_notifier(say)
        self._geo_orig = live._geo
        self.geo = {"country": "EE", "blocked": False, "ip": "1.2.3.4"}

        async def geo():
            return self.geo
        live._geo = geo
        self._spec_orig = live._user_spec
        live._user_spec = lambda: "user"
        rt.set("variants", ["C"])
        rt.set("live_variant", "C")
        rt.set("live_markets", ["btc:15m"])
        self.w = maker.add_window("btc", "15m", S, UP, DN)
        speed.reset()
        self.loop = asyncio.new_event_loop()

    def tearDown(self):
        live._geo = self._geo_orig
        live._user_spec = self._spec_orig
        pm_client.set_client(None)
        self.loop.close()

    def arun(self, coro):
        return self.loop.run_until_complete(coro)

    def step(self, dt=0.5):
        self.now += dt

        async def go():
            await live.step(self.now)
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())

    def order(self, side="Up"):
        return live._orders.get((self.w.key, side))


class TestLive(LiveBase):
    def test_enable_checks_balance(self):
        self.fake.balance = 3.0
        self.assertIn("меньше", self.arun(live.enable()))
        self.assertFalse(live.is_on())
        self.fake.balance = 50.0
        self.assertIn("включены", self.arun(live.enable()))
        self.assertTrue(live.is_on())

    def test_enable_refuses_restricted_server_country(self):
        for g in ({"country": "NL", "blocked": True}, {"country": "GB", "blocked": True},
                  {"country": "RO", "blocked": True}):
            self.geo = g
            msg = self.arun(live.enable())
            self.assertIn("не включаю", msg, g)
            self.assertFalse(live.is_on())
        self.geo = None                                                  # не узнали — включаем, но предупреждаем
        self.assertIn("проверить не получилось", self.arun(live.enable()))
        self.assertTrue(live.is_on())

    def test_off_does_nothing(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        self.assertEqual(self.fake.placed, [])

    def test_place_fill_cooldown(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        self.assertEqual(self.fake.placed, [(UP, 0.60, 5.0)])        # C — только фаворит
        self.assertEqual(set(self.fake.cleaned), {UP, DN})           # уборка старых заявок окна
        o = self.order()
        self.fake.orders[o.oid].update(matched=5.0, status="MATCHED")
        self.step(1.1)
        self.assertIsNone(self.order())
        f = [x for x in storage.fills_for_window("btc", "15m", S) if x["variant"] == "R"]
        self.assertEqual(len(f), 1)
        self.assertEqual((f[0]["side"], f[0]["price"], f[0]["shares"], f[0]["how"]), ("Up", 0.6, 5.0, "сверка"))
        self.step(5)
        self.assertEqual(len(self.fake.placed), 1)                   # пауза 60 с после исполнения
        self.step(60)
        self.assertEqual(len(self.fake.placed), 2)

    def test_replace_keeps_fill_before_cancel(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        o = self.order()
        self.fake.orders[o.oid]["matched"] = 2.0
        mirror(self.now, {0.61: 30}, {0.62: 20})
        self.step(2.5)
        self.assertIn(o.oid, self.fake.cancelled)
        f = [x for x in storage.fills_for_window("btc", "15m", S) if x["variant"] == "R"]
        self.assertEqual([(x["price"], x["shares"]) for x in f], [(0.6, 2.0)])
        self.assertEqual(self.fake.placed[-1], (UP, 0.61, 5.0))

    def test_fast_variant_cancels_real_order_on_binance_jump(self):
        rt.set("variants", ["H"])
        rt.set("live_variant", "H")
        rt.set("live_on", True)
        settings.LIVE_FAST_REQUOTE_SEC = 0.5
        binance_ws.reset()
        atr_feed.put("btc", 100.0, self.now)
        maker.threat_hooks.append(live.on_threat)
        try:
            mirror(self.now, {0.60: 30}, {0.61: 20})
            self.step()
            o = self.order()
            self.assertEqual(self.fake.placed, [(UP, 0.60, 5.0)])        # H — фаворит от 0.60
            binance_ws.put("btc", 90000.0, self.now - 0.8)
            binance_ws.put("btc", 89980.0, self.now)                     # −20 за 0.8 с → угроза для Up

            async def jump():
                maker.on_binance("btc", 89980.0, self.now)
                while live._tasks:
                    await asyncio.gather(*list(live._tasks))
            self.arun(jump())
            self.assertIn(o.oid, self.fake.cancelled)                    # сняли сразу, без шага цикла
            self.assertIsNone(self.order())
            self.step(0.5)
            self.assertEqual(len(self.fake.placed), 1)                   # пауза ⚡ 2 с
            self.step(2.0)
            self.assertEqual(len(self.fake.placed), 2)
            mirror(self.now, {0.61: 30}, {0.62: 20})
            self.step(0.6)                                               # быстрый — переставляет через 0.5 с
            self.assertEqual(self.fake.placed[-1], (UP, 0.61, 5.0))
        finally:
            maker.threat_hooks.remove(live.on_threat)

    def test_live_threat_only_for_own_variant_threshold(self):
        rt.set("variants", ["I", "J"])
        rt.set("live_variant", "I")
        rt.set("live_on", True)
        binance_ws.reset()
        atr_feed.put("btc", 100.0, self.now)
        maker.threat_hooks.append(live.on_threat)
        try:
            mirror(self.now, {0.60: 30}, {0.61: 30})                     # 25/55 без своей заявки — стоим
            self.step()
            self.assertIsNotNone(self.order())
            binance_ws.put("btc", 90000.0, self.now - 0.8)
            binance_ws.put("btc", 89992.0, self.now)                     # порог J, но не I
            maker.on_binance("btc", 89992.0, self.now)
            self.step(0.3)
            self.assertEqual(self.fake.cancelled, [])                    # реал повторяет I — стоит
        finally:
            maker.threat_hooks.remove(live.on_threat)

    def test_live_imbalance_ignores_own_order(self):
        rt.set("variants", ["I"])
        rt.set("live_variant", "I")
        rt.set("live_on", True)
        exchange_book(self.now, self.fake, {0.60: 30}, {0.61: 20})      # 30/50 — ставим Up 0.60 и Down 0.39
        self.step()
        o = self.order()
        self.assertIsNotNone(o)
        exchange_book(self.now, self.fake, {0.60: 10}, {0.61: 20})      # в стакане 15/25, чужих 10/30 < 0.4
        self.step(0.3)
        self.assertIn(o.oid, self.fake.cancelled)

    def test_slow_variant_ignores_binance_jump(self):
        rt.set("live_on", True)                                          # C — без ⚡
        binance_ws.reset()
        atr_feed.put("btc", 100.0, self.now)
        maker.threat_hooks.append(live.on_threat)
        try:
            mirror(self.now, {0.60: 30}, {0.61: 20})
            self.step()
            binance_ws.put("btc", 90000.0, self.now - 0.8)
            binance_ws.put("btc", 89980.0, self.now)
            maker.on_binance("btc", 89980.0, self.now)
            self.step(0.3)
            self.assertEqual(self.fake.cancelled, [])
            self.assertIsNotNone(self.order())
        finally:
            maker.threat_hooks.remove(live.on_threat)

    def test_post_only_cross_exception_is_not_an_error(self):
        rt.set("live_on", True)
        self.fake.raise_cross = True
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        self.assertEqual(live.state["errors"], 0)
        self.assertIsNone(self.order())
        self.fake.raise_cross = False
        self.step(0.5)
        self.assertIsNone(self.order())                                  # пауза 1 с после отказа
        self.step(0.6)
        self.assertIsNotNone(self.order())

    def test_not_found_right_after_placement_is_quiet_then_dropped(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        o = self.order()
        self.fake.unknown.add(o.oid)
        self.step(1.0)                                                   # 1 раз — тихо
        self.assertEqual(live.state["errors"], 0)
        self.assertIs(self.order(), o)
        for _ in range(4):
            self.step(1.5)
        self.assertEqual(live.state["errors"], 0)
        self.assertIsNot(self.order(), o)                                # 3 раза и > 5 с — убрали
        cols, rows = storage.table_rows("mk_live")
        self.assertIn("lost", [r[cols.index("kind")] for r in rows])

    def test_replace_does_not_wait_for_old_order_check(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        self.fake.calls.clear()
        mirror(self.now, {0.61: 30}, {0.62: 20})
        self.step(2.1)
        self.assertEqual(self.fake.calls[:2], ["cancel", "place"])      # сверка старой — уже после новой
        self.assertIn("get", self.fake.calls[2:])
        self.assertEqual(self.order().price, 0.61)

    def test_threat_while_placing_cancels_as_soon_as_placed(self):
        rt.set("variants", ["I"])
        rt.set("live_variant", "I")
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 30})

        async def go():
            self.fake.gate_place = asyncio.Event()
            await live.step(self.now)                                  # постановка повисла
            await asyncio.sleep(0)
            live.on_threat(self.w, "Up", self.now, {"I"})
            self.fake.gate_place.set()
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())
        self.assertEqual(len(self.fake.cancelled), 1)                   # снята сразу после постановки
        self.assertIsNone(self.order())

    def test_threat_cancel_not_blocked_by_fill_check(self):
        rt.set("variants", ["I"])
        rt.set("live_variant", "I")
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 30})
        self.step()
        o = self.order()

        async def go():
            self.fake.gate_get = asyncio.Event()
            self.now += 1.0
            await live.step(self.now)                                  # сверка повисла
            await asyncio.sleep(0)
            self.assertIn(o.key, live._polling)
            live.on_threat(self.w, "Up", self.now, {"I"})
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            self.assertIn(o.oid, self.fake.cancelled)                  # сняли, не дожидаясь сверки
            self.fake.gate_get.set()
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())
        self.assertIsNone(self.order())

    def test_book_change_cancels_without_waiting_for_loop(self):
        rt.set("variants", ["J"])
        rt.set("live_variant", "J")
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 30})
        self.step()
        o = self.order()
        self.assertIsNotNone(o)
        mirror(self.now, {0.60: 8}, {0.61: 40})                         # чужих покупателей 3/43 — условия кончились

        async def go():
            live.on_book(UP)                                           # без шага цикла
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())
        self.assertIn(o.oid, self.fake.cancelled)
        cols, rows = storage.table_rows("mk_live")
        notes = [r[cols.index("note")] for r in rows if r[cols.index("kind")] == "cancel"]
        self.assertTrue(any(n.startswith("условия закончились") for n in notes))

    def test_loop_does_not_reload_whole_day(self):
        rt.set("live_on", True)
        storage.fill_insert(ts=self.now - 60, variant="R", asset="btc", tf="5m", start_ts=int(self.now - 400),
                            side="Up", price=0.5, shares=5, usd=2.5, won=0, pnl=-2.5)
        storage.fill_insert(ts=self.now - 50, variant="A", asset="btc", tf="5m", start_ts=int(self.now - 400),
                            side="Up", price=0.5, shares=5, usd=2.5, won=0, pnl=-9.0)

        def boom(*a, **k):
            raise AssertionError("цикл реала не должен выгружать все исполнения дня")
        orig = storage.fills_between
        storage.fills_between = boom
        try:
            mirror(self.now, {0.60: 30}, {0.61: 20})
            for _ in range(3):
                self.step(0.05)
        finally:
            storage.fills_between = orig
        self.assertAlmostEqual(live.day_pnl(self.now, fresh=True), -2.5)     # только реал

    def test_latency_goes_to_shadow(self):
        for x in (0.3, 0.5, 0.4, 0.6, 0.45):
            live._lat_add("cancel", x)
        self.assertAlmostEqual(maker.shadow_lat["cancel"], 0.45)
        self.assertIn("снятие 0.45 с", live.latency_text())

    def test_caps(self):
        rt.set("live_on", True)
        rt.set("live_max_usd", 2.5)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        self.assertEqual(self.fake.placed, [])                       # на $2.5 по 0.60 — меньше 5 акций
        rt.set("live_max_usd", 5.0)
        self.step()
        self.assertEqual(self.fake.placed, [(UP, 0.60, 5.0)])
        o = self.order()
        self.fake.orders[o.oid].update(matched=5.0, status="MATCHED")
        self.step(1.1)
        rt.set("cool15", 0)
        self.step(1)
        self.assertEqual(len(self.fake.placed), 1)                   # потрачено $3, на остаток $2 — меньше 5 акций

    def test_post_only_reject_and_no_money(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.fake.reject = "post_only_would_cross"
        self.step()
        self.assertIsNone(self.order())
        self.assertTrue(live.is_on())
        self.fake.reject = "not_enough_balance"
        self.step(1.5)
        self.assertFalse(live.is_on())
        self.assertTrue(any("ВЫКЛЮЧЕНЫ" in t for t in self.said))

    def test_global_pause_stops_real(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        oid = self.order().oid
        rt.set("on", False)                                          # ⏸ Пауза в меню
        self.step(2.5)
        self.assertIn(oid, self.fake.cancelled)
        self.assertIsNone(self.order())

    def test_zone_end_cancels(self):
        rt.set("live_on", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        oid = self.order().oid
        self.now = S + 900 - 239
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step(0.1)
        self.assertIn(oid, self.fake.cancelled)
        self.assertIsNone(self.order())

    def test_day_loss_stop(self):
        rt.set("live_on", True)
        storage.fill_insert(ts=self.now, variant="R", asset="btc", tf="15m", start_ts=S - 900, side="Up", price=0.6,
                            shares=20, usd=12.0, won=0, pnl=-12.0)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        self.assertFalse(live.is_on())
        self.assertTrue(any("убыток" in t for t in self.said))

    def test_heartbeat_chain_and_mismatch(self):
        rt.set("live_on", True)
        self.step()
        self.step(1)
        self.assertEqual(self.fake.hb, [""])
        self.step(5)
        self.assertEqual(self.fake.hb, ["", "h1"])
        self.fake.hb_fail = "srv9"
        self.step(5)
        self.step(0.5)
        self.assertEqual(self.fake.hb[-1], "srv9")

    def test_redeem_after_win(self):
        settings.LIVE_REDEEM = True                     # по умолчанию выключено — забираешь сам на сайте
        self.addCleanup(setattr, settings, "LIVE_REDEEM", False)
        rt.set("live_on", True)
        storage.fill_insert(ts=self.now, variant="R", asset="btc", tf="15m", start_ts=S, side="Up", price=0.6,
                            shares=5, usd=3.0)
        maker.settle_window("btc", "15m", S, "Up", 90100.0, "chainlink")

        async def cid(slug):
            return "0xcond"
        market_discovery.get_condition_id = cid
        self.now = S + 900 + 61
        self.arun(live.slow(self.now))
        self.assertEqual(self.fake.redeemed, ["0xcond"])
        self.assertEqual(storage.redeem_get(maker.slug_of("btc", "15m", S))["status"], "ok")
        self.assertTrue(any("итог +2.00$" in t for t in self.said))
        self.arun(live.slow(self.now + 30))
        self.assertEqual(self.fake.redeemed, ["0xcond"])             # второй раз не гасим


class TestOwnOrdersInBook(LiveBase):
    """v6.5: биржа показывает наши заявки в стакане (свою — покупкой, другой стороны — зеркальной продажей),
    а тест — нет. Реал решает по стакану без себя, иначе он реагирует сам на себя."""

    def setUp(self):
        super().setUp()
        rt.set("live_on", True)
        rt.set("live_markets", ["btc:15m"])

    def use(self, v):
        rt.set("variants", [v])
        rt.set("live_variant", v)

    def react(self):
        async def go():
            live.on_book(UP)
            live.on_book(DN)
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())

    def test_improved_order_is_not_cancelled_by_itself(self):
        self.use("J")
        others = ({0.50: 30}, {0.53: 20})                           # спред 3 тика: Up 0.51, Down 0.48
        exchange_book(self.now, self.fake, *others)
        self.step()
        self.assertEqual(sorted(p for _, p, _ in self.fake.placed), [0.48, 0.51])
        for _ in range(6):
            exchange_book(self.now, self.fake, *others)             # биржа показала наши заявки
            self.react()
            self.step(0.6)
        self.assertEqual(self.fake.cancelled, [])   # до v6.5: одна на лучшей цене → «покупателей 0» → снимал
        self.assertEqual(len(self.fake.placed), 2)

    def test_no_self_chase(self):
        self.use("A")                               # A без доли покупателей: до v6.5 лез вверх за своей же заявкой
        others = ({0.50: 30}, {0.55: 20})
        for _ in range(4):
            exchange_book(self.now, self.fake, *others)
            self.react()
            self.step(2.1)
        self.assertEqual(sorted(p for _, p, _ in self.fake.placed), [0.46, 0.51])
        self.assertEqual(self.fake.cancelled, [])

    def test_order_in_flight_seen_in_book_is_not_cancelled(self):
        self.use("J")
        exchange_book(self.now, self.fake, {0.50: 30}, {0.53: 10})  # Up 30/40 — ставим 0.51; Down 10/40 — нет

        async def go():
            self.fake.gate_place = asyncio.Event()
            await live.step(self.now)                               # ответа биржи на постановку ещё нет,
            await asyncio.sleep(0)
            mirror(self.now, {0.51: 5, 0.50: 30}, {0.53: 10})       # а стакан уже показывает нашу заявку
            live.on_book(UP)
            self.now += 0.05
            await live.step(self.now)
            self.fake.gate_place.set()
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())
        self.assertEqual(self.fake.placed, [(UP, 0.51, 5.0)])
        self.assertEqual(self.fake.cancelled, [])
        self.assertIsNotNone(self.order("Up"))

    def test_two_tick_spread_second_side_does_not_buy_from_itself(self):
        self.use("A")
        exchange_book(self.now, self.fake, {0.49: 30}, {0.51: 30})  # тест поставил бы обе стороны на 0.50
        self.step()
        self.assertEqual(sorted(self.fake.placed), sorted([(UP, 0.50, 5.0), (DN, 0.49, 5.0)]))
        self.assertEqual(self.fake.cancelled, [])

    def test_cancelled_order_still_shown_by_book_is_not_chased(self):
        self.use("A")
        exchange_book(self.now, self.fake, {0.50: 30}, {0.55: 20})
        self.step()
        up = self.order("Up")
        self.assertEqual(up.price, 0.51)
        exchange_book(self.now, self.fake, {0.47: 30}, {0.55: 20})  # чужие покупатели ушли вниз; стакан ещё
        self.step(2.1)                                              # показывает нашу 0.51 и после её снятия
        self.assertIn(up.oid, self.fake.cancelled)
        self.assertEqual(self.order("Up").price, 0.48)              # не 0.52 — выше самого себя
        t = live.latency_text(self.now)
        self.assertIn("стоит в стакане: медиана 2.1 с", t)
        self.assertIn("постановок за 10 мин: 3", t)

    def test_no_new_order_until_cancelled_one_is_checked(self):
        self.use("J")
        exchange_book(self.now, self.fake, {0.60: 30}, {0.61: 20})
        self.step()
        up = self.order("Up")
        self.fake.orders[up.oid].update(matched=5.0, status="MATCHED")   # исполнилась — бот ещё не знает
        n_up = lambda: sum(1 for t, _, _ in self.fake.placed if t == UP)  # noqa: E731

        async def go():
            self.fake.gate_get = asyncio.Event()                         # сверка снятой повисла
            exchange_book(self.now, self.fake, {0.60: 8}, {0.61: 40})   # условия кончились — снимаем
            live.on_book(UP)
            for _ in range(3):
                await asyncio.sleep(0)
            self.assertIn(up.oid, self.fake.cancelled)
            exchange_book(self.now, self.fake, {0.60: 30}, {0.61: 20})  # условия вернулись
            self.now += 0.3
            await live.step(self.now)
            await asyncio.sleep(0)
            self.assertEqual(n_up(), 1)        # до v6.5 ставил сразу — и пропускал паузу после исполнения
            self.fake.gate_get.set()
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())
        self.step(1.0)
        self.assertEqual(n_up(), 1)                                      # сверили: исполнилась — пауза
        f = [x for x in storage.fills_for_window("btc", "15m", S) if x["variant"] == "R"]
        self.assertEqual([(x["side"], x["shares"]) for x in f], [("Up", 5.0)])


def trade_ev(tid, oid, amount, status="MATCHED"):
    return SimpleNamespace(type="trade", payload=SimpleNamespace(
        id=tid, status=status, maker_orders=(SimpleNamespace(order_id=oid, matched_amount=amount),)))


def order_ev(oid, et):
    return SimpleNamespace(type="order", payload=SimpleNamespace(id=oid, order_event_type=et))


class TestExactFills(LiveBase):
    """v6.6: исполнения — из потока биржи (время точное), сверка — запасная; у каждого исполнения — когда оно
    случилось относительно постановки и решения снять; у каждого снятия — какое условие кончилось."""

    def setUp(self):
        super().setUp()
        rt.set("live_on", True)

    def fills(self):
        return [x for x in storage.fills_for_window("btc", "15m", S) if x["variant"] == "R"]

    def notes(self, kind):
        cols, rows = storage.table_rows("mk_live")
        return [r[cols.index("note")] for r in rows if r[cols.index("kind")] == kind]

    def test_stream_fill_recorded_at_once_and_only_once(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        o = self.order()
        self.now += 0.4
        live.on_user_event(order_ev(o.oid, "PLACEMENT"), self.now - 0.3)
        live.on_user_event(trade_ev("t1", o.oid, "5"), self.now)
        f = self.fills()
        self.assertEqual([(x["shares"], x["how"], x["ts"]) for x in f], [(5.0, "поток", self.now)])
        self.assertIsNone(self.order())                              # исполнилась целиком — заявки на бирже нет
        live.on_user_event(trade_ev("t1", o.oid, "5", "MINED"), self.now + 5)   # та же сделка — пропуск
        self.fake.orders[o.oid].update(matched=5.0, status="MATCHED")
        self.step(1.1)
        self.assertEqual(len(self.fills()), 1)
        n = self.notes("fill")[0]
        self.assertIn("поток · через 0.40 с после постановки", n)
        self.assertIn("биржа поставила через 0.10 с после решения", n)

    def test_poll_first_then_stream_does_not_double(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        o = self.order()
        self.fake.orders[o.oid]["matched"] = 2.0
        self.step(1.1)                                               # сверка нашла 2
        live.on_user_event(trade_ev("t1", o.oid, "2"), self.now)     # поток опоздал — не дублируем
        self.assertEqual(live.stream["late"], 1)
        live.on_user_event(trade_ev("t2", o.oid, "3000000"), self.now)   # ещё 3 (в микро-единицах)
        self.fake.orders[o.oid].update(matched=5.0, status="MATCHED")
        self.step(1.1)
        self.assertEqual([(x["shares"], x["how"]) for x in self.fills()], [(2.0, "сверка"), (3.0, "поток")])

    def test_cancel_reason_and_fill_after_decision(self):
        rt.set("variants", ["J"])
        rt.set("live_variant", "J")
        mirror(self.now, {0.60: 30}, {0.61: 30})
        self.step()
        o = self.order()
        self.fake.orders[o.oid]["matched"] = 5.0                     # исполнилась, бот ещё не знает
        mirror(self.now, {0.60: 8}, {0.61: 40})                      # чужих покупателей 3/38 — условия кончились

        async def go():
            live.on_book(UP)
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.now += 0.2
        self.arun(go())
        c = self.notes("cancel")[0]
        self.assertIn("условия закончились: покупателей мало: 8% < 40%", c)
        n = self.notes("fill")[0]
        self.assertTrue(n.startswith("сверка"))
        self.assertIn("снять решили за 0.00 с до этого (условия закончились: покупателей мало", n)
        self.assertIn("🧾 снимали за 10 мин: покупателей мало — 1", live.why_text(self.now))
        self.assertIn("покупателей мало", live.status_line(self.now))

    def test_stream_loop_and_failure(self):
        async def run_once():
            t = asyncio.get_running_loop().create_task(live._user_stream())
            await asyncio.sleep(0)
            self.assertEqual(live.stream["state"], "✅")
            await self.fake.user_q.put(order_ev("нет-такой", "PLACEMENT"))
            await self.fake.user_q.put(None)
            await t
        self.arun(run_once())
        self.assertEqual(live.stream["events"], 1)
        self.assertIn("✅", live.stream_text())
        self.fake.sub_error = RuntimeError("нет доступа")

        async def fail():
            t = asyncio.get_running_loop().create_task(live.user_stream_forever())
            for _ in range(5):
                await asyncio.sleep(0)
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass
        self.arun(fail())
        self.assertEqual(live.stream["state"], "⚠️")
        self.assertIn("нет доступа", live.stream_text())
        self.assertIn("сверкой", live.stream_text())

    def test_cancel_of_vanished_order_frees_side(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.step()
        o = self.order()
        key = o.key
        live._busy.add(key)                       # шаг решил снять и пометил сторону,
        live.on_user_event(trade_ev("t1", o.oid, "5"), self.now)   # а поток успел: исполнилась целиком
        self.assertTrue(self.arun(live._cancel(key, "условия закончились: проверка")))
        self.assertNotIn(key, live._busy)         # иначе сторона молчала бы до конца окна

    def test_fill_seen_before_placement_answer_is_kept(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})

        async def go():
            self.fake.gate_place = asyncio.Event()
            await live.step(self.now)                                  # ответа на постановку ещё нет,
            await asyncio.sleep(0)
            live.on_user_event(trade_ev("t9", "o1", "5"), self.now - 0.02)   # а поток уже: «o1 исполнилась»
            self.now += 0.1
            self.fake.gate_place.set()
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())
        f = [x for x in storage.fills_for_window("btc", "15m", S) if x["variant"] == "R"]
        self.assertEqual([(x["shares"], x["how"]) for x in f], [(5.0, "поток")])
        self.assertAlmostEqual(f[0]["ts"], self.now - 0.12)               # с настоящим временем, а не ответа
        self.assertEqual(live._orphans, [])
        self.assertIn("через -0.", self.notes("fill")[0])                 # исполнилась раньше ответа биржи

    def test_cancel_latency_kinds_saved_and_restored(self):
        from src import maker as mk
        self.assertEqual(live.cancel_kind("⚡ рывок против стороны"), "cancel_jump")
        self.assertEqual(live.cancel_kind("условия закончились: ⚡ пауза после рывка"), "cancel_jump")
        self.assertEqual(live.cancel_kind("условия закончились: 🛡 защита"), "cancel_jump")
        self.assertEqual(live.cancel_kind("переставляю"), "cancel_move")
        self.assertEqual(live.cancel_kind("условия закончились: покупателей мало: 30% < 40%"), "cancel")
        for i in range(20):
            live._lat_add("cancel_jump", 0.4 + i * 0.01)
        self.assertEqual(len(mk.shadow_samples["cancel_jump"]), 20)          # тест сразу берёт замеры реала
        saved = storage.get_setting("lat_samples:cancel_jump")
        self.assertEqual(len(saved), 20)
        live.reset()
        mk.shadow_samples["cancel_jump"] = None
        live.load_latency()                                                  # после перезапуска — из базы
        self.assertEqual(len(mk.shadow_samples["cancel_jump"]), 20)
        self.assertAlmostEqual(live.lat_median("cancel_jump"), 0.495)
        live._lat_add("place", 0.2)
        live._lat_add("cancel", 0.1)
        self.assertIn("снятие 0.10 с, на рывке 0.49 с", live.latency_text(self.now))

    def test_reason_kinds(self):
        self.assertEqual(live.why_kind("условия закончились: покупателей мало: 35% < 40%"), "покупателей мало")
        self.assertEqual(live.why_kind("условия закончились: ⚡ пауза после рывка"), "⚡ пауза после рывка")
        self.assertEqual(live.why_kind("⚡ рывок против стороны"), "⚡ рывок Binance")
        self.assertEqual(live.why_kind("переставляю"), "переставляю")


class TestRealSniper(LiveBase):
    """v7.0 — 🔫 реал повторяет бумажного снайпера: тот же момент, та же цена, заявка FAK."""

    def setUp(self):
        super().setUp()
        from collections import deque
        self.bws, self.atr = binance_ws, atr_feed
        binance_ws.reset()
        atr_feed.reset()
        settings.PAPER_REAL_LAT = True
        maker.shadow_samples.update(cancel_jump=deque([0.4] * 20))
        self.w.taker_delay = 0.15
        rt.set("variants", ["T"])
        rt.set("live_variant", "T")
        rt.set("live_max_usd", 8.0)
        rt.set("live_max_shares", 10.0)
        maker.snipe_hooks.append(live.on_snipe)
        self.addCleanup(maker.snipe_hooks.remove, live.on_snipe)
        self.px = 90000.0
        atr_feed.put("btc", 100.0, self.now)
        mirror(self.now, {0.50: 30}, {0.52: 20})

    def jump(self, d=20.0):
        h = self.bws._hist.get("btc")
        if not h or h[-1][0] < self.now - 0.8:
            self.bws.put("btc", self.px, self.now - 0.8)
        self.px += d
        self.bws.put("btc", self.px, self.now)
        self.atr.put("btc", 100.0, self.now)

        async def go():
            maker.on_binance("btc", self.px, self.now)
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)          # дать отработать обратным вызовам «задача закончилась»
        self.arun(go())

    def real(self):
        return [f for f in storage.fills_between(0, self.now + 10) if f["variant"] == "R"]

    def events(self, kind="snipe"):
        return [dict(r) for r in storage.conn().execute("SELECT * FROM mk_live WHERE kind=? ORDER BY id", (kind,))]

    def test_fires_with_the_paper_twin_and_counts_the_fee(self):
        self.arun(live.enable())
        self.jump()
        self.assertEqual(self.fake.market, [(UP, "2.60", "0.52")])
        self.assertEqual(len(maker._snipes), 1)                   # бумажный T — в тот же момент
        f = self.real()
        self.assertEqual(len(f), 1)
        fee = 0.05 * 0.52 * 0.48
        self.assertEqual((f[0]["side"], f[0]["shares"], f[0]["how"]), ("Up", 5.0, "тейкер"))
        self.assertAlmostEqual(f[0]["price"], round(0.52 + fee, 6))
        self.assertAlmostEqual(f[0]["usd"], round(2.60 + 5 * fee, 6))
        self.assertAlmostEqual(f[0]["trig"], 0.2)
        self.assertAlmostEqual(f[0]["ask0"], 0.52)
        ev = self.events()
        self.assertTrue(ev[0]["note"].startswith("взял 5 по 0.520 + комиссия ≈1.25¢"))
        self.assertEqual(live.shots["hit"], 1)
        self.assertEqual(len(live._lat["taker"]), 1)
        self.assertAlmostEqual(live._pos[(self.w.key, "Up")][0], 5.0)
        self.assertIn("попал 1 из 1", live.status_line())
        self.assertIn("🔫 снайпер T", live.status_line())

    def test_miss_is_logged_not_an_error(self):
        self.arun(live.enable())
        self.fake.market_resp = SimpleNamespace(ok=False, code="fak_not_filled",
                                                message="no orders found to match with FAK order")
        self.jump(-20.0)
        self.assertEqual(self.fake.market[0][0], DN)
        self.assertEqual(self.real(), [])
        self.assertIn("мимо", self.events()[0]["note"])
        self.assertEqual((live.shots["miss"], live.shots["err"], live.state["errors"]), (1, 0, 0))

    def test_window_limits_and_one_shot_in_flight(self):
        rt.set("live_max_usd", 3.0)
        self.arun(live.enable())
        self.jump()
        self.now += 2.5
        self.jump()                                               # $2.66 уже потрачено — $3 не хватит
        self.assertEqual(len(self.fake.market), 1)
        self.assertEqual(live.shots["skip"], 1)
        live._busy.add((self.w.key, "Down"))                      # выстрел по Down ещё летит
        self.now += 2.5
        self.jump(-40.0)
        self.assertEqual(len(self.fake.market), 1)
        self.assertEqual(live.shots["skip"], 2)

    def test_small_price_still_spends_one_dollar(self):
        settings.SNIPE_MIN_PRICE = 0.10
        self.addCleanup(setattr, settings, "SNIPE_MIN_PRICE", 0.20)
        mirror(self.now, {0.12: 30}, {0.15: 20})
        self.arun(live.enable())
        self.jump()
        self.assertEqual(self.fake.market, [(UP, "1.00", "0.15")])

    def test_no_shots_below_the_price_floor(self):
        mirror(self.now, {0.12: 30}, {0.15: 20})                  # дешевле 0.20 — на бумаге теряли 44–67%
        self.arun(live.enable())
        self.jump()
        self.assertFalse(hasattr(self.fake, "market"))
        self.assertEqual(maker._snipes, [])

    def test_shot_time_is_split_and_misses_count_too(self):
        self.arun(live.enable())
        self.fake.market_resp = SimpleNamespace(ok=False, code="fak_not_filled",
                                                message="no orders found to match with FAK order")
        self.jump()
        self.assertEqual(self.fake.calls[-3:-1], ["create", "post"])    # подпись, потом отправка
        self.assertEqual(len(live._lat["taker"]), 1)              # v7.1: промах тоже — в задержки бумаги
        self.assertEqual(len(speed.parts["shot"]["j"]), 1)
        self.assertIn("ждали бота", self.events()[0]["note"])

    def test_exception_miss_is_measured(self):
        self.arun(live.enable())

        def boom(*_a):
            raise RuntimeError("no orders found to match with FAK order")
        self.fake.market_resp = boom
        self.jump()
        self.assertEqual((live.shots["miss"], live.shots["err"]), (1, 0))
        self.assertEqual(len(live._lat["taker"]), 1)

    def test_no_money_turns_real_off(self):
        self.arun(live.enable())
        self.fake.market_resp = SimpleNamespace(ok=False, code="not_enough_balance", message="нет денег")
        self.jump()
        self.assertFalse(live.is_on())

    def test_only_when_on_and_same_variant_and_market(self):
        self.jump()                                               # реал выключен
        self.assertFalse(hasattr(self.fake, "market"))
        self.arun(live.enable())
        rt.set("live_variant", "V")                               # реал — V, выстрелил бумажный T
        self.now += 2.5
        self.jump()
        self.assertFalse(hasattr(self.fake, "market"))
        rt.set("live_variant", "T")
        rt.set("live_markets", ["btc:5m"])                        # этот рынок — не реала
        self.now += 2.5
        self.jump()
        self.assertFalse(hasattr(self.fake, "market"))

    def test_sniper_mode_holds_no_maker_orders_and_prepares_markets(self):
        self.arun(live.enable())
        o = live.LOrder(key=(self.w.key, "Up"), slug=self.w.slug, token=UP, side="Up", price=0.5, size=5, oid="old",
                        placed=self.now)
        self.fake.orders["old"] = dict(token=UP, price=0.5, size=5.0, matched=0.0, status="LIVE")
        live._orders[o.key] = o
        self.step()
        self.assertIn("old", self.fake.cancelled)                 # от мейкера осталась — сняли
        self.assertEqual(self.fake.placed, [])                    # мейкерских заявок снайпер не ставит
        self.assertEqual(sorted(self.fake.signed), sorted([UP, DN]))   # рынок подготовлен, заявок не отправлено
        self.assertEqual(live.wanted_why(self.w, "Up", self.now, False)[2], "реал — снайпер, в стакане не стоит")

    def test_enabling_sniper_turns_on_its_paper_twin(self):
        rt.set("variants", ["J"])
        self.assertIn("снайпер T", self.arun(live.enable()))
        self.assertIn("T", rt.get("variants"))

    def test_real_shots_become_the_paper_latency(self):
        for _ in range(20):
            live._lat_add("taker", 0.6)
        self.assertAlmostEqual(maker.snipe_lat("T", self.w), 0.6)
        self.assertEqual(storage.get_setting("lat_samples:taker"), [0.6] * 20)

    def test_delayed_answer_is_checked_later(self):
        live.SNIPE_RECHECK_SEC = 0.0
        self.addCleanup(setattr, live, "SNIPE_RECHECK_SEC", 2.0)
        self.arun(live.enable())
        self.fake.orders["d1"] = dict(token=UP, price=0.52, size=5.0, matched=5.0, status="MATCHED")
        self.fake.market_resp = SimpleNamespace(ok=True, order_id="d1", status="delayed", making_amount=0,
                                                taking_amount=0)
        self.jump()
        f = self.real()
        self.assertEqual((len(f), f[0]["shares"]), (1, 5.0))
        self.assertIn("сверка", self.events()[-1]["note"])


class TestProbesAndCorrections(LiveBase):
    """v7.1 — 🧪 пробные заявки (где наша секунда) и сообщение об исправлении итога окна."""

    def setUp(self):
        super().setUp()
        mirror(self.now, {0.50: 30}, {0.52: 20})

    def go(self, fn):
        async def run():
            fn()
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)
        self.arun(run())

    def test_probe_on_jump_buys_at_one_cent_and_never_fills(self):
        rt.set("probe_on", True)
        self.go(lambda: live.on_jump("btc", 20.0, self.now))
        self.assertEqual(self.fake.market, [(UP, "1", "0.01")])  # в сторону рывка, по 0.01 — дешевле продажи 0.52
        self.assertEqual(len(speed.parts["probe"]["j"]), 1)
        ev = [dict(r) for r in storage.conn().execute("SELECT * FROM mk_live WHERE kind='probe'")]
        self.assertTrue(ev[0]["note"].startswith("рывок · ждали бота"))
        self.assertEqual((live.probe["n"], live.probe["filled"]), (1, 0))
        self.now += 5
        self.go(lambda: live.on_jump("btc", -20.0, self.now))    # раньше 10 с — не шлём
        self.assertEqual(len(self.fake.market), 1)
        self.now += 6
        self.go(lambda: live.on_jump("btc", -20.0, self.now))
        self.assertEqual(self.fake.market[-1], (DN, "1", "0.01"))

    def test_no_probe_when_off_or_when_it_could_fill(self):
        self.go(lambda: live.on_jump("btc", 20.0, self.now))     # выключено
        self.assertFalse(hasattr(self.fake, "market"))
        rt.set("probe_on", True)
        mirror(self.now, {0.97: 30}, {0.99: 20})                 # у Down продажа 0.03 — по 0.01 почти рядом
        book_stream._books[DN]["asks"] = {0.03: 20}
        self.go(lambda: live.on_jump("btc", -20.0, self.now))
        self.assertEqual(self.fake.market, [(UP, "1", "0.01")])  # выбрал Up, где продажа 0.99

    def calm(self, now):
        async def run():
            await live.probe_calm(now)
            while live._tasks:
                await asyncio.gather(*list(live._tasks))
                await asyncio.sleep(0)
        self.arun(run())

    def test_calm_probe_prepares_market_first(self):
        rt.set("probe_on", True)
        self.calm(self.now)
        self.assertFalse(hasattr(self.fake, "market"))           # сначала — подготовка рынка (подпись без отправки)
        self.assertEqual(sorted(self.fake.signed), sorted([UP, DN]))
        self.calm(self.now + 1)
        self.assertEqual(len(speed.parts["probe"]["c"]), 1)
        speed.mark_jump(self.now + 40)
        self.calm(self.now + 40)                                 # на рывке спокойную не шлём
        self.assertEqual(len(speed.parts["probe"]["c"]), 1)
        self.assertIn("сделано 1", live.probe_text())

    def test_correction_message(self):
        row = dict(asset="btc", tf="5m", start_ts=S, outcome="Up", slug="btc-updown-5m-1")
        self.go(lambda: live.on_correction(row, "Down", {"R": 4.38, "T": 1.0}, {"R": -5.62, "T": -2.0}))
        self.assertTrue(any("Исправление итога" in t and "+4.38$ → -5.62$" in t and "официально Down" in t
                            for t in self.said))
        self.said.clear()
        self.go(lambda: live.on_correction(row, "Down", {"T": 1.0}, {"T": -2.0}))    # реала в окне не было — молчим
        self.assertEqual(self.said, [])


if __name__ == "__main__":
    unittest.main()
