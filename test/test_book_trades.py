"""Лента сделок и объёмы уровней в живом стакане."""
import unittest

from src import book_stream


class TestBookTrades(unittest.TestCase):
    def setUp(self):
        book_stream._books.clear()
        self.got = []
        book_stream.add_trade_listener(self.fn)

    def tearDown(self):
        book_stream.remove_trade_listener(self.fn)

    def fn(self, asset, price, size, side, server_ms, recv_ms):
        self.got.append((asset, price, size, side, server_ms))

    def test_trade_event(self):
        book_stream._handle_message({"event_type": "last_trade_price", "asset_id": "T", "price": "0.456",
                                     "size": "219.2", "side": "BUY", "timestamp": "1750428146322"}, 1)
        self.assertEqual(self.got, [("T", 0.456, 219.2, "BUY", 1750428146322)])
        book_stream._handle_message({"event_type": "last_trade_price", "asset_id": "T", "price": "1.5", "size": "3"}, 1)
        book_stream._handle_message({"event_type": "last_trade_price", "asset_id": "T", "price": "0.5", "size": "0"}, 1)
        self.assertEqual(len(self.got), 1)                       # мусор не передаём

    def test_levels(self):
        book_stream._handle_message({"event_type": "book", "asset_id": "T", "bids": [{"price": "0.60", "size": "30"}],
                                     "asks": [{"price": "0.62", "size": "5"}, {"price": "0.63", "size": "7"}]}, 1)
        self.assertEqual(book_stream.level_size("T", "bid", 0.60), 30.0)
        self.assertEqual(book_stream.level_size("T", "bid", 0.59), 0.0)
        self.assertEqual(book_stream.ask_size_upto("T", 0.62), 5.0)
        self.assertEqual(book_stream.ask_size_upto("T", 0.63), 12.0)


if __name__ == "__main__":
    unittest.main()
