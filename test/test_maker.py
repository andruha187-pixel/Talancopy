"""Мейкер (тест без денег): цена заявки, очередь, исполнение по ленте сделок и по стакану, лимиты, защита,
итог окна, статистика, файлы, меню."""
import asyncio
import os
import tempfile
import time
import unittest
import zipfile

from config import settings
from src import atr_feed, binance_ws, book_stream, maker, reporting, runtime_state as rt, stats, storage

S = 1_796_000_100 // 900 * 900
UP, DN = "tok_up", "tok_dn"


def book(token, bids, asks, now):
    book_stream._books[token] = {"bids": dict(bids), "asks": dict(asks), "received_ms": int(now * 1000),
                                 "tick_size": 0.01}


def mirror(now, bids_up, asks_up):
    """Стакан Up и зеркальный Down (как на Polymarket)."""
    book(UP, bids_up, asks_up, now)
    book(DN, {round(1 - p, 2): s for p, s in asks_up.items()}, {round(1 - p, 2): s for p, s in bids_up.items()}, now)


class Base(unittest.TestCase):
    def setUp(self):
        storage.init_db(":memory:")
        rt.reset_cache()
        maker.reset()
        book_stream._books.clear()
        binance_ws.reset()
        atr_feed.reset()
        self.now = S + 100.0
        maker._now = lambda: self.now
        settings.MAKER_LATENCY_SEC = 0.3
        settings.MAKER_REQUOTE_SEC = 1.0
        self._real_lat = settings.PAPER_REAL_LAT
        settings.PAPER_REAL_LAT = False           # старые тесты — на прежней модели задержек (точные числа);
        self.addCleanup(setattr, settings, "PAPER_REAL_LAT", self._real_lat)   # честная — в TestRealLatency
        rt.set("variants", ["A"])                 # в большинстве тестов — один вариант
        self.w = maker.add_window("btc", "15m", S, UP, DN)

    def tick(self, dt=0.5):
        self.now += dt
        maker.step(self.now)


class TestPrice(Base):
    def test_join_when_spread_one_tick(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now), 0.60)
        self.assertAlmostEqual(maker.desired_price(self.w, "Down", self.now), 0.39)

    def test_improve_when_spread_two_ticks(self):
        mirror(self.now, {0.60: 30}, {0.62: 20})
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now), 0.61)
        self.assertAlmostEqual(maker.desired_price(self.w, "Down", self.now), 0.39)
        rt.set("improve", False)
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now), 0.60)

    def test_price_limits_and_bad_book(self):
        mirror(self.now, {0.97: 30}, {0.98: 20})
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now))       # дороже 0.95
        self.assertIsNone(maker.desired_price(self.w, "Down", self.now))     # 0.02 — дешевле 0.10
        book(UP, {0.60: 10}, {0.59: 10}, self.now)                           # кривой стакан
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now))
        book(UP, {0.60: 10}, {0.61: 10}, self.now - 200)                     # протухший стакан
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now))


class TestFills(Base):
    def place_up(self, bids, asks):
        mirror(self.now, bids, asks)
        self.tick()                    # ставим обе стороны
        self.now += 0.5                # заявки «встали»
        return self.w.orders[("A", "Up")]

    def test_queue_then_fill(self):
        o = self.place_up({0.60: 30}, {0.61: 20})
        self.assertAlmostEqual(o.price, 0.60)
        self.assertAlmostEqual(o.queue, 30)
        maker.on_trade(UP, 0.60, 20, "SELL", 1, None)
        self.assertAlmostEqual(o.queue, 10)
        self.assertEqual(self.w.fills, 0)
        maker.on_trade(UP, 0.60, 12, "SELL", 2, None)
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 2)
        maker.on_trade(UP, 0.60, 10, "SELL", 3, None)
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 5)
        self.assertIsNone(self.w.orders[("A", "Up")])
        self.assertAlmostEqual(self.w.pos[("A", "Up")][1], 3.0)

    def test_trade_through_our_price(self):
        self.place_up({0.60: 30}, {0.61: 20})
        maker.on_trade(UP, 0.59, 3, "SELL", 1, None)
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 3)
        f = storage.fills_for_window("btc", "15m", S)[0]
        self.assertEqual(f["how"], "насквозь")
        self.assertAlmostEqual(f["price"], 0.60)

    def test_down_token_trade_is_mirrored_and_deduped(self):
        self.place_up({0.60: 0.0001}, {0.62: 20})                 # перебили: Up 0.61, очередь ~0
        self.assertAlmostEqual(self.w.orders[("A", "Up")].price, 0.61)
        maker.on_trade(DN, 0.40, 2, "BUY", 777, None)             # = Up 0.60 < 0.61 → насквозь
        maker.on_trade(UP, 0.60, 2, "SELL", 777, None)            # та же сделка по другому токену
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 2)
        self.assertAlmostEqual(self.w.pos[("A", "Down")][0], 0)          # Down стоит 0.39: сделка 0.40 — выше

    def test_not_active_before_latency(self):
        mirror(self.now, {0.60: 0}, {0.61: 20})
        self.tick()
        maker.on_trade(UP, 0.55, 10, "SELL", 1, None)              # заявка ещё не «встала»
        self.assertEqual(self.w.fills, 0)

    def test_seller_in_book_only_when_enabled(self):
        o = self.place_up({0.60: 30}, {0.62: 20})
        mirror(self.now, {0.60: 30}, {0.61: 7})
        maker.check_cross(self.w, self.now)
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 0)         # по умолчанию не считаем

    def test_seller_in_book_fills_improved_bid(self):
        rt.set("cross_fill", True)
        o = self.place_up({0.60: 30}, {0.62: 20})
        self.assertAlmostEqual(o.price, 0.61)
        mirror(self.now, {0.60: 30}, {0.61: 7})                    # продавец встал по нашей цене
        maker.check_cross(self.w, self.now)
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 5)

    def test_queue_shrinks_with_level(self):
        o = self.place_up({0.60: 30}, {0.61: 20})
        mirror(self.now, {0.60: 12}, {0.61: 20})
        self.tick()
        self.assertAlmostEqual(o.queue, 12)


class TestManage(Base):
    def test_caps(self):
        rt.set("max_shares", 5)
        mirror(self.now, {0.60: 0}, {0.61: 20})
        self.tick()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 50, "SELL", 1, None)
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 5)
        self.tick()
        self.assertIsNone(self.w.orders[("A", "Up")])                    # лимит стороны
        self.assertIsNotNone(self.w.orders[("A", "Down")])
        rt.set("max_usd", 3.0)
        self.tick()
        self.assertIsNone(self.w.orders[("A", "Down")])                  # лимит $ на окно

    def test_requote_throttle_and_queue_reset(self):
        rt.set("cross_fill", True)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.tick()
        mirror(self.now, {0.61: 8}, {0.62: 20})
        self.tick(0.3)
        self.assertAlmostEqual(self.w.orders[("A", "Up")].price, 0.60)   # ещё рано переставлять
        self.tick(1.0)
        o = self.w.orders[("A", "Up")]
        self.assertAlmostEqual(o.price, 0.61)
        self.assertAlmostEqual(o.queue, 8)
        self.assertEqual(self.w.moves, 1)
        # Down стоял 0.39, а продажа Down опустилась до 0.39 — продавец исполнил бы нас
        self.assertAlmostEqual(self.w.pos[("A", "Down")][0], 5)
        self.assertEqual(storage.fills_for_window("btc", "15m", S)[0]["how"], "продавец в стакане")

    def test_zone_end_cancels(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.tick()
        self.assertIsNotNone(self.w.orders[("A", "Up")])
        self.now = S + 900 - 239
        mirror(self.now, {0.60: 30}, {0.61: 20})
        maker.step(self.now)
        self.assertIsNone(self.w.orders[("A", "Up")])
        self.assertIsNone(self.w.orders[("A", "Down")])

    def test_guard(self):
        mirror(self.now, {0.60: 30}, {0.61: 20})
        atr_feed.put("btc", 100.0, self.now)
        self.tick()
        self.assertIsNotNone(self.w.orders[("A", "Up")])
        binance_ws.put("btc", 90000.0, self.now - 2)
        binance_ws.put("btc", 90060.0, self.now)                   # 60 за 2 с ≥ 0.5 × 100
        self.tick(0.1)
        self.assertIsNone(self.w.orders[("A", "Up")])
        self.assertEqual(len(storage.guards_between(0, self.now + 1)), 1)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.tick(1.0)
        self.assertIsNone(self.w.orders[("A", "Up")])                    # пауза
        self.now += 10
        binance_ws.put("btc", 90061.0, self.now)
        mirror(self.now, {0.60: 30}, {0.61: 20})
        maker.step(self.now)
        self.assertIsNotNone(self.w.orders[("A", "Up")])


class TestSettle(Base):
    def test_settle_pnl_and_stats(self):
        mirror(self.now, {0.60: 0}, {0.61: 20})
        self.tick()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 5, "SELL", 1, None)              # Up 5 по 0.60
        maker.on_trade(UP, 0.40, 5, "BUY", 2, None)               # нет: Up 0.40 < 0.60? → насквозь Up (уже исполнена)
        maker.on_trade(DN, 0.38, 5, "SELL", 3, None)              # Down 5 по 0.39 (насквозь)
        sh = {s: self.w.pos[("A", s)][0] for s in ("Up", "Down")}
        self.assertAlmostEqual(sh["Up"], 5)
        self.assertAlmostEqual(sh["Down"], 5)
        pnl = maker.settle_window("btc", "15m", S, "Up", 90100.0, "chainlink")
        self.assertAlmostEqual(pnl["A"], 5 - 3.0 - 1.95, places=6)
        fl = storage.fills_for_window("btc", "15m", S)
        self.assertEqual(sorted((f["side"], f["won"]) for f in fl), [("Down", 0), ("Up", 1)])
        txt = stats.stats_text(self.now)
        self.assertIn("→ +0.05$", txt)
        self.assertIn("BTC 15m", txt)
        self.assertIn("итог", stats.day_report_text(self.now + 86400))

    def test_restart_restores_position(self):
        mirror(self.now, {0.60: 0}, {0.61: 20})
        self.tick()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 5, "SELL", 1, None)
        maker.reset()
        w = maker.add_window("btc", "15m", S, UP, DN)
        self.assertAlmostEqual(w.pos[("A", "Up")][0], 5)
        self.assertAlmostEqual(w.pos[("A", "Up")][1], 3.0)


class TestCooldown(Base):
    def test_pause_after_fill(self):
        mirror(self.now, {0.60: 0}, {0.61: 20})
        self.tick()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 5, "SELL", 1, None)
        self.assertIsNone(self.w.orders[("A", "Up")])
        self.tick(30)
        self.assertIsNone(self.w.orders[("A", "Up")])                 # 15m — пауза 60 с
        self.assertIsNotNone(self.w.orders[("A", "Down")])
        self.tick(31)
        self.assertIsNotNone(self.w.orders[("A", "Up")])
        rt.set("cool15", 0)
        maker.on_trade(UP, 0.50, 5, "SELL", 2, None)
        self.tick(0.5)
        self.assertIsNotNone(self.w.orders[("A", "Up")])


class TestVariants(Base):
    def test_e_and_f(self):
        mirror(self.now, {0.55: 30}, {0.56: 20})
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now, "E"))      # прошло 11% окна
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now, "F"))      # фаворит 0.55 < 0.60
        self.now = S + 400
        mirror(self.now, {0.62: 30}, {0.63: 20})
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "E"), 0.62)
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "F"), 0.62)
        self.assertIsNone(maker.desired_price(self.w, "Down", self.now, "F"))

    def test_migration_keeps_old_results_apart(self):
        storage.fill_insert(ts=self.now, variant="C", asset="btc", tf="5m", start_ts=S, side="Up", price=0.5,
                            shares=5, usd=2.5, won=1, pnl=2.5)
        rt.set("variants", ["A", "B", "C", "D"])
        self.assertTrue(rt._migrate_v7(self.now))
        self.assertEqual(storage.fills_between(0, self.now + 1)[0]["variant"], "C1")
        self.assertEqual(rt.get("variants"), ["A", "I", "J", "K", "L", "M", "N", "P", "S", "T", "U", "V"])
        self.assertFalse(rt._migrate_v7(self.now))
        txt = stats.stats_text(self.now)
        self.assertIn("Первый тест", txt)
        self.assertIn("C1", txt)

    def test_variant_prices(self):
        rt.set("variants", ["A", "B", "C", "D"])
        mirror(self.now, {0.60: 30, 0.59: 12}, {0.61: 20})
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "B"), 0.59)
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "C"), 0.60)   # фаворит
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now, "D"))
        self.assertIsNone(maker.desired_price(self.w, "Down", self.now, "C"))
        self.assertAlmostEqual(maker.desired_price(self.w, "Down", self.now, "D"), 0.39)  # аутсайдер

    def test_variants_fill_independently(self):
        rt.set("variants", ["A", "B", "C", "D"])
        mirror(self.now, {0.60: 0.0001, 0.59: 3}, {0.61: 20})
        self.tick()
        self.now += 0.5
        self.assertAlmostEqual(self.w.orders[("B", "Up")].queue, 3)
        maker.on_trade(UP, 0.59, 4, "SELL", 1, None)           # ниже A и C — насквозь; у B: очередь 3, нам 1
        self.assertAlmostEqual(self.w.pos[("A", "Up")][0], 4)
        self.assertAlmostEqual(self.w.pos[("C", "Up")][0], 4)
        self.assertAlmostEqual(self.w.pos[("B", "Up")][0], 1)
        self.assertAlmostEqual(self.w.pos[("D", "Up")][0], 0)
        res = maker.settle_window("btc", "15m", S, "Down", None, "chainlink")
        self.assertAlmostEqual(res["A"], -2.4)
        self.assertAlmostEqual(res["B"], -0.59)
        txt = stats.stats_text(self.now)
        for v in "ABCD":
            self.assertIn(f"{v} — ", txt)
        self.assertIn("По дням", txt)


class TestFast(Base):
    def setUp(self):
        super().setUp()
        rt.set("variants", ["A", "G", "I"])
        settings.MAKER_CANCEL_LATENCY_SEC = 0.2
        settings.FAST_REQUOTE_SEC = 0.3
        atr_feed.put("btc", 100.0, self.now)

    def test_binance_jump_cancels_threatened_side_with_latency(self):
        rt.set("cool15", 0)                                      # здесь проверяем только паузу ⚡
        mirror(self.now, {0.60: 30, 0.59: 10}, {0.61: 25})
        self.tick()
        self.now += 0.5
        self.assertIsNotNone(self.w.orders[("G", "Up")])
        binance_ws.put("btc", 90000.0, self.now - 0.8)
        binance_ws.put("btc", 89980.0, self.now)                 # −20 за 0.8 с ≥ 0.15 × 100 → угроза для Up
        maker.on_binance("btc", 89980.0, self.now)
        self.assertIsNone(self.w.orders[("G", "Up")])             # снятие отправлено
        self.assertIsNotNone(self.w.orders[("A", "Up")])          # медленный A стоит
        self.assertIsNotNone(self.w.orders[("G", "Down")])        # Down не трогаем
        self.assertEqual(self.w.fast_guards, 1)
        self.now += 0.1
        maker.on_trade(UP, 0.59, 3, "SELL", 1, None)             # ещё не дошло снятие — исполнили
        self.assertAlmostEqual(self.w.pos[("G", "Up")][0], 3)
        self.now += 0.2
        maker.on_trade(UP, 0.58, 5, "SELL", 2, None)             # снятие дошло — больше нет
        self.assertAlmostEqual(self.w.pos[("G", "Up")][0], 3)
        self.tick(0.5)
        self.assertIsNone(self.w.orders[("G", "Up")])             # пауза ⚡ 2 с
        self.tick(2.0)
        self.assertIsNotNone(self.w.orders[("G", "Up")])

    def test_imbalance_gate(self):
        mirror(self.now, {0.60: 5}, {0.61: 50})                  # покупателей мало: 5/(5+50)
        self.tick()
        self.assertIsNone(self.w.orders[("I", "Up")])
        self.assertIsNotNone(self.w.orders[("G", "Up")])
        self.assertIsNotNone(self.w.orders[("I", "Down")])        # у Down наоборот: 50/(50+5)

    def test_fill_context_has_binance_moves_and_imbalance(self):
        mirror(self.now, {0.60: 40}, {0.61: 10})
        binance_ws.put("btc", 90000.0, self.now - 2.5)
        binance_ws.put("btc", 90010.0, self.now - 0.9)
        binance_ws.put("btc", 90012.0, self.now)
        self.tick()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 5, "SELL", 1, None)
        f = storage.fills_for_window("btc", "15m", S)[0]
        self.assertAlmostEqual(f["imb"], 0.8)
        self.assertIsNotNone(f["bn_mv3"])

    def test_storage_adds_new_columns_to_old_db(self):
        import sqlite3
        import os
        path = os.path.join(tempfile.mkdtemp(), "old.db")
        c = sqlite3.connect(path)
        old = storage.SCHEMA.replace(",\n    imb REAL, bn_mv1 REAL, bn_mv3 REAL, trig REAL, lat REAL, ask0 REAL\n",
                                     "\n")                                               # схема v3, без новых колонок
        self.assertNotIn("bn_mv1", old)
        c.executescript(old)
        c.close()
        storage.init_db(path)
        cols = {r[1] for r in storage.conn().execute("PRAGMA table_info(mk_fills)")}
        self.assertTrue({"imb", "bn_mv1", "bn_mv3", "trig", "lat", "ask0"} <= cols)
        self.assertIn("fast_guards", {r[1] for r in storage.conn().execute("PRAGMA table_info(mk_windows)")})

    def test_schema_2_to_4_turns_on_new_variants(self):
        storage.set_setting("schema", 2)
        rt.set("variants", ["A", "C", "E", "F"])
        rt.set("size", 7)
        self.assertTrue(rt._migrate_v7(self.now))
        self.assertEqual(rt.get("variants"), ["A", "I", "J", "K", "L", "S"])
        self.assertEqual(rt.get("size"), 7.0)                      # остальное не трогаем
        self.assertEqual(rt.get("live_variant"), "J")

    def test_schema_3_to_4_keeps_chosen_live_variant(self):
        storage.set_setting("schema", 3)
        rt.set("variants", ["A", "F", "G", "H", "I"])
        rt.set("live_variant", "G")                               # выбрал сам — не трогаем
        self.assertIn("v5", rt._migrate_v7(self.now))
        self.assertEqual(rt.get("variants"), ["A", "I", "J", "K", "L", "S"])
        self.assertEqual(rt.get("live_variant"), "G")
        self.assertEqual(rt._migrate_v7(self.now), "")
        storage.set_setting("schema", 3)
        rt.set("live_variant", "H")                               # старый вариант по умолчанию — на лидера J
        rt._migrate_v7(self.now)
        self.assertEqual(rt.get("live_variant"), "J")

    def test_strict_fast_variant_j_reacts_to_smaller_jump(self):
        rt.set("variants", ["I", "J"])
        rt.set("cool15", 0)
        mirror(self.now, {0.60: 30}, {0.61: 25})                 # покупателей 30/55 — I и J стоят
        self.tick()
        self.now += 0.5
        self.assertIsNotNone(self.w.orders[("I", "Up")])
        self.assertIsNotNone(self.w.orders[("J", "Up")])
        binance_ws.put("btc", 90000.0, self.now - 0.8)
        binance_ws.put("btc", 89992.0, self.now)                 # −8 за 0.8 с: ≥ 0.05×100, но < 0.15×100
        maker.on_binance("btc", 89992.0, self.now)
        self.assertIsNone(self.w.orders[("J", "Up")])             # J чувствительнее — снял
        self.assertIsNotNone(self.w.orders[("I", "Up")])          # I — нет
        self.assertEqual(self.w.fast_guards, 0)                   # счётчик рывков — по общему порогу
        self.tick(0.5)
        self.assertIsNone(self.w.orders[("J", "Up")])             # пауза ⚡ только у J
        self.assertIsNotNone(self.w.orders[("I", "Up")])
        self.tick(2.0)
        self.assertIsNotNone(self.w.orders[("J", "Up")])

    def test_schema_4_to_6_adds_shadow_and_l(self):
        storage.set_setting("schema", 4)
        rt.set("variants", ["A", "G", "I", "K"])
        self.assertIn("v6", rt._migrate_v7(self.now))
        self.assertEqual(rt.get("variants"), ["A", "I", "K", "L", "S"])
        self.assertEqual(rt.get("live_variant"), "J")

    def test_schema_8_or_9_to_11_turns_on_candidates_and_snipers(self):
        for cur in (8, 9):
            storage.set_setting("schema", cur)
            rt.set("variants", ["A", "I", "J", "S"])
            msg = rt._migrate_v7(self.now)
            self.assertIn("v6.8", msg)
            self.assertIn("честная бумага", msg)
            self.assertIn("v6.9", msg)
            self.assertEqual(rt.get("variants"), ["A", "I", "J", "M", "N", "P", "S", "T", "U", "V"])
            self.assertEqual(storage.get_setting("schema_since"), self.now)
            self.assertEqual(rt._migrate_v7(self.now), "")

    def test_schema_7_to_8_message_only(self):
        storage.set_setting("schema", 7)
        rt.set("live_variant", "J")
        self.assertIn("v6.6", rt._migrate_v7(self.now))
        self.assertEqual(rt.get("live_variant"), "J")
        self.assertEqual(rt._migrate_v7(self.now), "")

    def test_schema_6_to_7_keeps_settings(self):
        storage.set_setting("schema", 6)
        rt.set("variants", ["A", "I", "J", "K", "L", "S"])
        rt.set("live_variant", "L")
        self.assertIn("v6.5", rt._migrate_v7(self.now))
        self.assertEqual(rt.get("variants"), ["A", "I", "J", "K", "L", "S"])
        self.assertEqual(rt.get("live_variant"), "L")
        self.assertEqual(rt._migrate_v7(self.now), "")

    def test_schema_5_to_6_real_goes_to_j(self):
        storage.set_setting("schema", 5)
        rt.set("variants", ["A", "G", "I", "J", "K", "S"])
        rt.set("live_variant", "I")
        self.assertIn("v6.2", rt._migrate_v7(self.now))
        self.assertEqual(rt.get("variants"), ["A", "I", "J", "K", "L", "S"])
        self.assertEqual(rt.get("live_variant"), "J")
        self.assertIn("правило J", maker.variant_text("S"))

    def test_l_is_strict_fast_and_strict_buyers(self):
        self.assertAlmostEqual(maker.fast_k("L"), maker.fast_k("J"))
        self.assertAlmostEqual(maker.imb_min("L"), 0.70)

    def test_shadow_follows_live_rule_caps_markets_and_latency(self):
        rt.set("variants", ["S"])
        rt.set("live_variant", "K")
        rt.set("live_markets", ["btc:15m"])
        rt.set("live_max_usd", 4)
        from collections import deque
        maker.shadow_samples.update(place=deque([0.8] * 20), cancel=deque([0.6] * 20))   # замеры реала
        mirror(self.now, {0.60: 30}, {0.61: 25})                 # покупателей 55% < 70% — K (и S) не ставит
        self.tick()
        self.assertIsNone(self.w.orders[("S", "Up")])
        mirror(self.now, {0.60: 80}, {0.61: 20})
        self.tick(1.1)
        o = self.w.orders[("S", "Up")]
        self.assertIsNotNone(o)
        self.assertAlmostEqual(o.active_at - o.placed, 0.8)      # встаёт с задержкой реала
        self.assertEqual(o.size, 5.0)                             # $4 / 0.60 → 6, но не больше размера реала (5)
        maker.cancel(self.w, ("S", "Up"), "проверка", self.now + 5)
        self.assertAlmostEqual(self.w.dying[-1].cancel_at, self.now + 5 + 0.6)   # снимается с задержкой реала
        rt.set("live_markets", ["btc:5m"])                       # не рынок реала — тень не котирует
        self.tick(2.0)
        self.assertIsNone(self.w.orders[("S", "Up")])
        self.assertIn("правило K", maker.variant_text("S"))

    def test_shadow_takes_real_latency_spread_not_median(self):
        from collections import deque
        xs = {maker.shadow_delay("cancel_jump") for _ in range(400)}      # замеров нет — замер реала 07.12
        self.assertTrue(xs <= set(maker.DEFAULT_LAT["cancel_jump"]))
        self.assertGreater(max(xs), 1.0)                                  # с хвостом медленных снятий
        maker.shadow_samples["place"] = deque([0.2] * 10 + [2.5] * 10)   # хвост медленных ответов биржи
        xs = {maker.shadow_delay("place") for _ in range(200)}
        self.assertEqual(xs, {0.2, 2.5})                                 # тень попадает и в хвост

    def test_k_needs_clear_buyer_majority(self):
        rt.set("variants", ["I", "K"])
        mirror(self.now, {0.60: 30}, {0.61: 25})                 # 0.55: I ставит, K — нет
        self.tick()
        self.assertIsNotNone(self.w.orders[("I", "Up")])
        self.assertIsNone(self.w.orders[("K", "Up")])
        mirror(self.now, {0.60: 80}, {0.61: 20})                 # 0.80 — оба
        self.tick(1.1)
        self.assertIsNotNone(self.w.orders[("K", "Up")])
        self.assertAlmostEqual(maker.imbalance(UP, ({0.60: 60}, None)), 20 / 40)    # своя заявка не в счёт
        # своя заявка — вся лучшая покупка: смотрим на следующий чужой уровень, а не на «покупателей ноль»
        mirror(self.now, {0.61: 5, 0.60: 30}, {0.63: 20})
        self.assertAlmostEqual(maker.imbalance(UP, ({0.61: 5}, None)), 30 / 50)
        self.assertEqual(maker.desired_price(self.w, "Up", self.now, "I", ({0.61: 5}, {})), 0.61)
        self.assertIsNone(maker.desired_price(self.w, "Up", self.now, "I"))      # тест себя в стакане не видит
        # своя заявка Down (0.38 → в стакане Up продажа 0.62): цену Up держим ниже неё — купить у себя нельзя
        mirror(self.now, {0.60: 30}, {0.62: 5, 0.63: 20})
        self.assertEqual(maker.desired_price(self.w, "Up", self.now, "I", ({}, {0.62: 5})), 0.61)
        mirror(self.now, {0.60: 30}, {0.61: 5, 0.62: 20})
        self.assertEqual(maker.desired_price(self.w, "Up", self.now, "I", ({}, {0.61: 5})), 0.60)


class TestRealLatency(Base):
    """v6.8 — честная бумага: у всех вариантов настоящие задержки биржи по видам; на рывке снятие медленное."""

    def setUp(self):
        super().setUp()
        from collections import deque
        settings.PAPER_REAL_LAT = True
        settings.FAST_REQUOTE_SEC = 0.3
        maker.shadow_samples.update(place=deque([0.2] * 20), cancel=deque([0.1] * 20),
                                    cancel_move=deque([0.3] * 20), cancel_jump=deque([0.9] * 20))
        atr_feed.put("btc", 100.0, self.now)
        rt.set("cool15", 0)

    def jump_down(self):
        binance_ws.put("btc", 90000.0, self.now - 0.8)
        binance_ws.put("btc", 89980.0, self.now)                 # −20 за 0.8 с — угроза для Up
        maker.on_binance("btc", 89980.0, self.now)

    def test_all_variants_real_latency_by_kind(self):
        rt.set("variants", ["A", "J"])
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.tick()
        a, j = self.w.orders[("A", "Up")], self.w.orders[("J", "Up")]
        self.assertAlmostEqual(a.active_at - a.placed, 0.2)
        self.assertAlmostEqual(j.active_at - j.placed, 0.2)
        self.now += 0.5
        maker.cancel(self.w, ("A", "Up"), "проверка", self.now)
        self.assertAlmostEqual(self.w.dying[-1].cancel_at, self.now + 0.1)   # и у A снятие не мгновенное
        self.jump_down()
        self.assertIs(self.w.dying[-1], j)
        self.assertAlmostEqual(j.cancel_at, self.now + 0.9)                  # на рывке — медленное
        self.tick(2.5)
        o = self.w.orders[("J", "Down")]
        mirror(self.now, {0.58: 30}, {0.59: 20})                             # цена ушла — перестановка
        self.tick(1.1)
        self.assertIn(o, self.w.dying)
        self.assertAlmostEqual(o.cancel_at - self.now, 0.3, places=6)

    def test_paper_gets_sniped_while_slow_jump_cancel_flies(self):
        rt.set("variants", ["J"])
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.tick()
        self.now += 0.5
        self.jump_down()                                         # решили снять Up — снятие идёт 0.9 с
        self.now += 0.5
        maker.on_trade(UP, 0.59, 10, "SELL", 1, None)            # снайпер продал ниже нашей цены через 0.5 с
        f = [x for x in storage.fills_between(0, self.now + 1) if x["variant"] == "J"]
        self.assertEqual([(x["side"], x["price"], x["how"]) for x in f], [("Up", 0.60, "насквозь")])

    def test_old_model_escapes_the_same_snipe(self):
        settings.PAPER_REAL_LAT = False
        settings.MAKER_CANCEL_LATENCY_SEC = 0.2
        rt.set("variants", ["J"])
        mirror(self.now, {0.60: 30}, {0.61: 20})
        self.tick()
        self.now += 0.5
        self.jump_down()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 10, "SELL", 1, None)            # старая модель «успела уйти» за 0.2 с
        self.assertEqual([x for x in storage.fills_between(0, self.now + 1) if x["variant"] == "J"], [])

    def test_candidates_m_n_p(self):
        rt.set("variants", ["J", "M", "N", "P"])
        mirror(self.now, {0.60: 30}, {0.63: 20})                 # спред 3 тика
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "J"), 0.61)   # перебивает
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "M"), 0.60)   # в очередь
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "N"), 0.59)   # на тик ниже
        self.assertAlmostEqual(maker.desired_price(self.w, "Up", self.now, "P"), 0.61)
        self.tick()
        self.now += 0.5
        self.jump_down()
        self.assertAlmostEqual(self.w.fast_until[("J", "Up")], self.now + 2.0)
        self.assertAlmostEqual(self.w.fast_until[("P", "Up")], self.now + 10.0)        # P ждёт 10 с
        self.assertIn("M — как J, но не перебивает", maker.variant_text("M"))


class TestSnipers(Base):
    """v6.9 — 🔫 снайперы-тейкеры: на рывке Binance покупают выигрывающую сторону по старой цене продажи, с
    настоящей задержкой «долёта» до биржи и комиссией тейкера в цене."""

    def setUp(self):
        super().setUp()
        from collections import deque
        settings.PAPER_REAL_LAT = True
        maker.shadow_samples.update(place=deque([0.2] * 20), cancel=deque([0.1] * 20),
                                    cancel_move=deque([0.3] * 20), cancel_jump=deque([0.4] * 20))
        atr_feed.put("btc", 100.0, self.now)
        rt.set("variants", ["T"])
        self.px = 90000.0
        self.w.taker_delay = 0.0                                 # удержание биржи — в отдельных тестах ниже

    def jump(self, d=20.0):
        """Цена Binance за 0.8 с уходит на d (±20 — 0.2 ATR) от текущей."""
        h = binance_ws._hist.get("btc")
        if not h or h[-1][0] < self.now - 0.8:
            binance_ws.put("btc", self.px, self.now - 0.8)
        self.px += d
        binance_ws.put("btc", self.px, self.now)
        maker.on_binance("btc", self.px, self.now)

    def fills(self, v="T"):
        return [x for x in storage.fills_between(0, self.now + 1) if x["variant"] == v]

    def shots(self):
        return [dict(r) for r in storage.conn().execute("SELECT * FROM mk_orders WHERE action='snipe' ORDER BY id")]

    def test_hit_at_stale_ask_after_latency_with_fee(self):
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump()
        self.assertEqual(len(maker._snipes), 1)
        s = maker._snipes[0]
        self.assertEqual((s["v"], s["side"], s["limit"], s["ask0"]), ("T", "Up", 0.52, 0.52))
        self.assertAlmostEqual(s["due"] - self.now, 0.4, places=5)   # настоящая задержка на рывке (cancel_jump)
        self.assertEqual(self.w.orders[("T", "Up")], None)        # в стакане снайпер не стоит
        self.now += 0.3
        maker.process_snipes(self.now)
        self.assertEqual(self.fills(), [])                        # ещё «летит»
        self.tick(0.2)
        f = self.fills()
        self.assertEqual(len(f), 1)
        fee = 0.05 * 0.52 * 0.48
        self.assertEqual((f[0]["side"], f[0]["shares"], f[0]["how"]), ("Up", 5.0, "тейкер"))
        self.assertAlmostEqual(f[0]["price"], round(0.52 + fee, 6))
        self.assertAlmostEqual(f[0]["usd"], round(5 * (0.52 + fee), 6))
        self.assertAlmostEqual(f[0]["trig"], 0.2)
        self.assertAlmostEqual(f[0]["lat"], 0.4)
        self.assertAlmostEqual(f[0]["ask0"], 0.52)
        sh = self.shots()
        self.assertEqual((sh[0]["size"], sh[0]["price"]), (5.0, 0.52))
        self.assertTrue(sh[0]["note"].startswith("взял · рывок 0.20 ATR · задержка 0.40 с · было 0.52 · стало 0.52"))
        self.assertEqual(maker.snipe_stats["T"], {"try": 1, "hit": 1, "miss": 0})
        maker.settle_window("btc", "15m", S, "Up", None, "gamma")
        self.assertAlmostEqual(self.fills()[0]["pnl"], round(5 - 5 * (0.52 + fee), 6))   # комиссия — в итоге

    def test_miss_when_price_ran_away_before_arrival(self):
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump()
        self.now += 0.2
        mirror(self.now, {0.53: 30}, {0.55: 20})                 # снайперы быстрее нас забрали 0.52
        self.tick(0.3)
        self.assertEqual(self.fills(), [])
        sh = self.shots()
        self.assertEqual(sh[0]["size"], 0.0)
        self.assertIn("мимо · рывок 0.20 ATR · задержка 0.40 с · было 0.52 · стало 0.55", sh[0]["note"])
        self.assertEqual(maker.snipe_stats["T"], {"try": 1, "hit": 0, "miss": 1})
        self.assertIn("T 0 из 1 (0%)", maker.snipe_text())

    def test_takes_only_what_is_left_and_v_pays_up_to_two_ticks(self):
        rt.set("variants", ["T", "V"])
        book(UP, {0.50: 30}, {0.52: 3, 0.53: 20}, self.now)
        book(DN, {0.47: 20, 0.48: 3}, {0.50: 30}, self.now)
        self.jump()
        self.assertEqual(sorted(s["limit"] for s in maker._snipes), [0.52, 0.54])
        self.tick(0.5)
        t, v = self.fills("T"), self.fills("V")
        self.assertEqual(t[0]["shares"], 3.0)                      # по 0.52 лежало только 3
        self.assertAlmostEqual(t[0]["price"], round(0.52 + 0.05 * 0.52 * 0.48, 6))
        cost = 3 * 0.52 + 2 * 0.53
        fee = 3 * 0.05 * 0.52 * 0.48 + 2 * 0.05 * 0.53 * 0.47
        self.assertEqual(v[0]["shares"], 5.0)
        self.assertAlmostEqual(v[0]["price"], round((cost + fee) / 5, 6))

    def test_u_is_the_fast_upper_bound(self):
        rt.set("variants", ["U"])
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump(-20.0)                                          # падение — покупаем Down
        s = maker._snipes[0]
        self.assertEqual((s["side"], s["limit"]), ("Down", 0.50))
        self.assertAlmostEqual(s["due"] - self.now, 0.05, places=5)
        self.tick(0.1)
        self.assertEqual(self.fills("U")[0]["side"], "Down")

    def test_one_shot_per_side_per_jump_and_small_moves_ignored(self):
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump(10.0)                                           # 0.1 ATR — мало
        self.assertEqual(maker._snipes, [])
        self.jump()                                               # ещё +20 — уже 0.3 ATR за секунду
        self.assertEqual(len(maker._snipes), 1)
        self.now += 0.5
        self.jump()                                               # тот же рывок через 0.5 с — пауза 2 с
        self.assertEqual(len(maker._snipes) + len(self.fills()), 1)
        self.now += 1.5
        self.jump(-20.0)                                          # в другую сторону — можно
        self.assertEqual(maker._snipes[-1]["side"], "Down")
        self.now += 2.0
        self.jump()
        self.assertEqual(maker._snipes[-1]["side"], "Up")
        self.assertEqual(maker.snipe_stats["T"]["try"], 3)

    def test_no_shots_late_out_of_range_bad_book_or_off(self):
        mirror(self.now, {0.96: 30}, {0.97: 20})                 # дороже 0.95
        self.jump()
        self.assertEqual(maker._snipes, [])
        mirror(self.now, {0.50: 30}, {0.52: 20})
        book(UP, {0.50: 30}, {0.52: 20}, self.now - 200)          # протухший стакан
        self.jump()
        self.assertEqual(maker._snipes, [])
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.now = self.w.end - 4                                 # меньше 5 с до конца
        atr_feed.put("btc", 100.0, self.now)
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump()
        self.assertEqual(maker._snipes, [])
        self.now = S + 200
        atr_feed.put("btc", 100.0, self.now)
        mirror(self.now, {0.50: 30}, {0.52: 20})
        rt.set("variants", ["J"])                                 # снайпер выключен
        self.jump()
        self.assertEqual(maker._snipes, [])

    def test_window_limits_apply(self):
        settings.SNIPE_MAX_USD = 5.0                             # свой лимит снайпера: набрали ≥ лимита — стоп
        self.addCleanup(setattr, settings, "SNIPE_MAX_USD", 100.0)
        rt.set("max_usd", 1.0)                                   # лимит мейкеров снайпера не касается
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump()
        self.tick(0.5)
        self.now += 2.0
        self.jump()                                               # $2.66 < $5 — ещё можно
        self.tick(0.5)
        self.now += 2.0
        self.jump()                                               # $5.32 ≥ $5 — хватит
        self.tick(0.5)
        self.assertEqual(len(self.fills()), 2)
        self.assertEqual(maker.snipe_stats["T"]["try"], 2)

    def test_makers_unaffected_and_live_never_runs_a_sniper(self):
        from src import live
        rt.set("variants", ["J", "T"])
        mirror(self.now, {0.60: 30}, {0.62: 20})
        self.tick()
        self.assertIsNotNone(self.w.orders[("J", "Up")])
        self.assertIsNone(self.w.orders[("T", "Up")])
        self.assertIsNone(self.w.orders[("T", "Down")])
        rt.set("live_variant", "T")
        self.assertEqual(maker.live_variant(), "J")              # тень S остаётся мейкером
        self.assertEqual(live.variant(), "T")                    # v7.0: реал может быть снайпером
        self.assertTrue(live.is_sniper())
        self.assertIn("🔫 снайпер", maker.variant_text("T"))
        self.assertIn("T", live.LIVE_VARIANTS)
        self.assertNotIn("U", live.LIVE_VARIANTS)                # идеальная скорость — только на бумаге

    def test_schema_10_to_11_adds_snipers_keeps_since(self):
        storage.set_setting("schema", 10)
        storage.set_setting("schema_since", 123.0)
        rt.set("variants", ["A", "I", "J", "S"])
        msg = rt._migrate_v7(self.now)
        self.assertIn("v6.9", msg)
        self.assertIn("v7.0", msg)
        self.assertIn("снайпер", msg)
        self.assertEqual(rt.get("variants"), ["A", "I", "J", "S", "T", "U", "V"])
        self.assertEqual(storage.get_setting("schema_since"), 123.0)    # ⚔️ мейкеров считаем дальше с v6.8
        self.assertEqual(rt._migrate_v7(self.now), "")

    def test_schema_11_to_12_only_news(self):
        storage.set_setting("schema", 11)
        rt.set("variants", ["A", "T"])
        msg = rt._migrate_v7(self.now)
        self.assertIn("v7.0", msg)
        self.assertIn("удержание", msg)
        self.assertEqual(rt.get("variants"), ["A", "T"])
        self.assertEqual(rt._migrate_v7(self.now), "")

    def test_schema_12_to_13_only_news(self):
        storage.set_setting("schema", 12)
        rt.set("variants", ["A", "T"])
        msg = rt._migrate_v7(self.now)
        self.assertIn("v7.1", msg)
        self.assertIn("Пробные заявки", msg)
        self.assertNotIn("v7.0", msg)
        self.assertEqual(rt._migrate_v7(self.now), "")

    def test_fee_rates(self):
        self.assertAlmostEqual(maker.fee_rate("btc"), 0.05)
        self.assertAlmostEqual(maker.fee_rate("eth"), 0.01)

    def test_exchange_hold_is_added_to_our_latency(self):
        self.w.taker_delay = 0.25                                 # рынок сказал: держим тейкера 250 мс
        mirror(self.now, {0.50: 30}, {0.52: 20})
        self.jump()
        self.assertAlmostEqual(maker._snipes[0]["due"] - self.now, 0.4 + 0.25, places=5)
        self.w.taker_delay = None                                 # рынок не сказал — TAKER_DELAY_SEC
        self.assertAlmostEqual(maker.snipe_lat("T", self.w), 0.4 + settings.TAKER_DELAY_SEC)
        self.assertAlmostEqual(maker.snipe_lat("U", self.w), 0.05 + settings.TAKER_DELAY_SEC)
        self.assertIn("нет данных", maker.hold_text())

    def test_real_shots_replace_the_estimate(self):
        from collections import deque
        self.w.taker_delay = 0.15
        maker.shadow_samples["taker"] = deque([0.7] * 19)
        self.assertAlmostEqual(maker.snipe_lat("T", self.w), 0.4 + 0.15)    # меньше 20 настоящих — оценка
        maker.shadow_samples["taker"] = deque([0.7] * 20)
        self.assertAlmostEqual(maker.snipe_lat("T", self.w), 0.7)           # удержание уже внутри замера
        self.assertAlmostEqual(maker.snipe_lat("U", self.w), 0.05 + 0.15)   # U — всегда идеальная скорость
        self.assertIn("из 20 настоящих выстрелов", maker.hold_text())
        self.assertIn("BTC 15m 150 мс", maker.hold_text())

    def test_hold_comes_from_market_data(self):
        from src import market_discovery
        ev = {"slug": "x", "markets": [{"conditionId": "c", "clobTokenIds": '["a", "b"]', "takerDelayMs": 250}]}
        self.assertEqual(market_discovery._taker_delay(ev), 250.0)
        self.assertIsNone(market_discovery._taker_delay({"markets": [{}]}))
        market_discovery.taker_delay_ms["btc-updown-5m-" + str(S)] = 150.0
        self.addCleanup(market_discovery.taker_delay_ms.clear)
        w = maker.add_window("btc", "5m", S, "t1", "t2")
        self.assertAlmostEqual(w.taker_delay, 0.15)


class TestTwapSettle(Base):
    """v7.1 — быстрый итог окна по средним Chainlink (правило Polymarket с 07.08.2026) и исправление итога."""

    def setUp(self):
        super().setUp()
        from src import chainlink_feed, speed
        self.cl, self.speed = chainlink_feed, speed
        chainlink_feed.reset()
        self.addCleanup(chainlink_feed.reset)
        speed.reset()

    def test_twap_math_and_gaps(self):
        for i in range(61):
            self.cl.add_point("btc", S + i, 100.0 + (10.0 if i >= 30 else 0.0))
        self.assertAlmostEqual(self.cl.twap("btc", S, S + 60), 105.0)
        self.assertAlmostEqual(self.cl.twap("btc", S + 30, S + 60), 110.0)
        self.assertIsNone(self.cl.twap("btc", S + 50, S + 70))      # отрезок ещё не закончился
        self.cl.reset()
        for t in (S, S + 1, S + 40):
            self.cl.add_point("btc", t, 100.0)
        self.assertIsNone(self.cl.twap("btc", S, S + 40))            # дыра 39 с — не верим

    def test_strike_is_the_average_before_start(self):
        for i in range(-30, 2):
            self.cl.add_point("btc", S + i, 200.0 if i >= -10 else 100.0)
        self.assertAlmostEqual(self.cl.strike_for("s1", "btc", S, 30.0, S + 1), (20 * 100 + 10 * 200) / 30)
        self.cl.reset()
        self.cl.add_point("btc", S - 1, 150.0)                       # точки после начала ещё нет
        self.assertIsNone(self.cl.strike_for("s2", "btc", S, 30.0, S + 1))      # ждём
        self.assertEqual(self.cl.strike_for("s2", "btc", S, 30.0, S + 11), 150.0)   # дальше — по снимку

    def _window_with_real_buy(self):
        maker.add_window("btc", "5m", S, "u5", "d5")
        storage.fill_insert(ts=S + 100, variant="R", asset="btc", tf="5m", start_ts=S, side="Up", price=0.56,
                            shares=10.0, usd=5.6, t_left=200.0, how="тейкер")
        for i in range(-30, 1):
            self.cl.add_point("btc", S + i, 100.0)                   # цена, которую надо побить, — 100
        for i in range(1, 300):
            self.cl.add_point("btc", S + i, 101.0)                   # последние 30 с — 101 …
        self.cl.add_point("btc", S + 299.5, 99.0)                    # … и только последние полсекунды 99
        self.cl.add_point("btc", S + 300, 99.0)

    def test_settle_uses_closing_average_not_the_last_print(self):
        self._window_with_real_buy()
        self.now = S + 300 + 25
        asyncio.run(maker.settle_due(self.now))
        row = storage.conn().execute("SELECT * FROM mk_windows WHERE tf='5m' AND start_ts=?", (S,)).fetchone()
        self.assertEqual(row["outcome"], "Up")                       # по снимку было бы Down (99 < 100)
        self.assertGreater(row["cl_end"], 100.0)

    def test_official_mismatch_resettles_and_calls_hooks(self):
        from src import market_discovery
        self._window_with_real_buy()
        self.now = S + 300 + 25
        asyncio.run(maker.settle_due(self.now))
        got = []
        maker.correction_hooks.append(lambda row, off, old, new: got.append((row["outcome"], off, old, new)))
        self.addCleanup(maker.correction_hooks.clear)
        orig = market_discovery.get_resolution

        async def res(_slug):
            return "DOWN"
        market_discovery.get_resolution = res
        self.addCleanup(setattr, market_discovery, "get_resolution", orig)
        self.now = S + 300 + 300
        asyncio.run(maker.confirm_due(self.now))
        self.assertEqual(len(got), 1)
        before, off, old, new = got[0]
        self.assertEqual((before, off), ("Up", "Down"))
        self.assertAlmostEqual(old["R"], 10 - 5.6)
        self.assertAlmostEqual(new["R"], -5.6)

    def test_jump_marks_and_where_text(self):
        self.assertTrue(self.speed.mark_jump(100.0))                 # начало рывка
        self.assertFalse(self.speed.mark_jump(101.0))                # продолжение
        self.assertTrue(self.speed.in_jump(102.5))
        self.assertFalse(self.speed.in_jump(103.5))
        self.speed.add_parts("probe", 0.01, 0.02, 0.10, True)
        self.speed.add_parts("probe", 0.002, 0.02, 0.05, False)
        t = self.speed.where_text()
        self.assertIn("ждали бота 10 + подпись 20 + сеть и биржа 100 = 130 мс", t)
        self.assertIn("спокойно — ждали бота 2 + подпись 20 + сеть и биржа 50 = 72 мс", t)

    def test_binance_jump_fires_jump_hooks_once(self):
        got = []
        maker.jump_hooks.append(lambda a, chg, now: got.append((a, chg)))
        self.addCleanup(maker.jump_hooks.clear)
        atr_feed.put("btc", 100.0, self.now)
        binance_ws.put("btc", 90000.0, self.now - 0.8)
        binance_ws.put("btc", 90020.0, self.now)
        maker.on_binance("btc", 90020.0, self.now)
        binance_ws.put("btc", 90030.0, self.now + 0.1)
        maker.on_binance("btc", 90030.0, self.now + 0.1)             # тот же рывок — второй раз не зовём
        self.assertEqual(got, [("btc", 20.0)])


class TestStatsT(unittest.TestCase):
    def test_tstat(self):
        from src import stats
        f = lambda i, p: dict(pnl=p, asset="btc", tf="5m", start_ts=i)   # noqa: E731
        t, n = stats.tstat([f(i, p) for i, p in enumerate([1.0, 2.0, 1.5, 0.5, 1.2, 0.8])])
        self.assertEqual(n, 6)
        self.assertGreater(t, 4)
        t, n = stats.tstat([f(1, 1.0), f(1, -3.0), f(2, 1.0)])           # два исполнения одного окна — одно окно
        self.assertEqual((t, n), (None, 2))
        self.assertEqual(stats.t_part([]), "")


class TestFilesAndMenu(Base):
    def test_build_files(self):
        settings.REPORTS_DIR = tempfile.mkdtemp(prefix="mk_rep_")
        mirror(self.now, {0.60: 0}, {0.61: 20})
        self.tick()
        self.now += 0.5
        maker.on_trade(UP, 0.59, 5, "SELL", 1, None)
        self.w.path.append([800.0, 0.6, 0.61, 0.39, 0.4, 30, 20, 90000.0, 90001.0, 50.0, 0.6, 0.39])
        maker._flush_window(self.w)
        paths = reporting.build_files(self.now)
        self.assertEqual(len(paths), 1)
        names = zipfile.ZipFile(paths[0]).namelist()
        for n in ("fills.csv", "windows.csv", "orders.csv", "guard.csv", "paths.csv"):
            self.assertIn(n, names)
        fills = zipfile.ZipFile(paths[0]).read("fills.csv").decode()
        self.assertIn("насквозь", fills)
        self.assertIn("trig,lat,ask0", fills.splitlines()[0])
        storage.order_event(self.now - 4 * 86400, "T", "btc", "15m", S, "Up", "snipe", 0.5, 0.0, 0.4, "старый")
        storage.order_event(self.now, "T", "btc", "15m", S, "Up", "snipe", 0.5, 5.0, 0.4, "свежий")
        from src import speed
        speed.reset()
        speed.add_parts("probe", 0.01, 0.02, 0.1, True)
        z = zipfile.ZipFile(reporting.build_files(self.now)[0])
        self.assertIn("probe:всего,рывок,1", z.read("speed.csv").decode())
        orders = z.read("orders.csv").decode()
        self.assertIn("свежий", orders)
        self.assertNotIn("старый", orders)                          # выстрелов много — в выгрузке 3 дня

if __name__ == "__main__":
    unittest.main()


class TestSpeed(unittest.TestCase):
    def test_ping_and_text(self):
        from types import SimpleNamespace
        from src import speed

        class Fake:
            def __init__(self):
                self.urls = []

            async def get(self, url):
                self.urls.append(url)
                return SimpleNamespace(raise_for_status=lambda: None)
        fake = Fake()
        res = asyncio.run(speed.ping_clob(n=3, client=fake))
        self.assertEqual(len(fake.urls), 4)
        self.assertTrue(fake.urls[0].endswith("/time"))
        self.assertIn("median", res)
        speed._pm_lag.extend([40, 60, 50])
        speed._bn_lag.extend([120, 140])
        speed._loop_lag.extend([1, 2, 3])
        t = speed.text(res, "⏱ биржа: заявка 0.42 с, снятие 0.52 с")
        self.assertIn("Запрос к бирже Polymarket", t)
        self.assertIn("медиана 50 мс", t)
        self.assertIn("заявка 0.42 с", t)
        self.assertIn("колокация", t)
        self.assertNotIn("Дублин", t)
        self.assertIn("❌", speed.verdict(300))
        self.assertIn("✅", speed.verdict(2))

    def test_geo(self):
        from types import SimpleNamespace
        from src import speed

        class Fake:
            def __init__(self, cc):
                self.cc = cc

            async def get(self, url):
                return SimpleNamespace(raise_for_status=lambda: None,
                                       json=lambda: {"blocked": self.cc != "EE", "country": self.cc, "ip": "1.2.3.4"})
        # NL и IE: в документации API закрыт только сайт, но в справке Polymarket — полностью; реал оттуда не запускаем
        for cc, want in (("IE", "в справке Polymarket страна закрыта"), ("NL", "закрыта полностью"),
                         ("GB", "только закрывать"), ("DE", "только закрывать"), ("IR", "заблокирована"),
                         ("RO", "Polymarket отвечает"), ("EE", "ограничений нет")):
            g = asyncio.run(speed.geo(client=Fake(cc)))
            self.assertIn(want, speed.geo_text(g), cc)
        self.assertEqual(speed.restricted({"country": "EE", "blocked": False}), "")
        self.assertEqual(speed.restricted(None), "")
        self.assertIn("не получилось", speed.geo_text(None))
        self.assertIn("Страна сервера", speed.text(None, "", geo_info={"country": "IE"}))
