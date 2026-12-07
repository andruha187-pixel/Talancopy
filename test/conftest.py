"""httpx / websockets / telegram / eth_account в тестовом окружении может не быть — стабим (нужны только при импорте)."""
import os
import sys
import types
from unittest.mock import MagicMock

for _name in ("httpx", "websockets", "eth_account", "eth_account.messages"):
    if _name not in sys.modules:
        try:
            __import__(_name)
        except ImportError:
            _m = types.ModuleType(_name)
            _m.__getattr__ = lambda attr: MagicMock()
            sys.modules[_name] = _m


class _Btn:
    def __init__(self, text, callback_data=None, **_kw):
        self.text, self.callback_data = text, callback_data


class _Markup:
    def __init__(self, rows):
        self.inline_keyboard = [list(r) for r in rows]


try:
    import telegram  # noqa: F401
except ImportError:
    _tg = types.ModuleType("telegram")
    _tg.Update, _tg.InlineKeyboardButton, _tg.InlineKeyboardMarkup = object, _Btn, _Markup
    _tge = types.ModuleType("telegram.ext")
    _tge.__getattr__ = lambda attr: MagicMock()
    _tg.ext = _tge
    sys.modules["telegram"], sys.modules["telegram.ext"] = _tg, _tge

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
