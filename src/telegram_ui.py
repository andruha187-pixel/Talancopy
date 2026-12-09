"""
Телеграм: меню 🔎 сканера кошельков (v8.0). Мейкер и реальные заявки выключены — бот ничего не покупает.

/menu:
  🏆 Топ         — стратегии, прошедшие отбор (по таймфреймам; по надёжности или по прибыли) → карточка кошелька
  ⭐ Наблюдение  — выбранные кошельки: каждая сделка — в базу с обстановкой, 🔔 — сообщение на каждый вход
  📡 Сканер      — как идёт перебор рынков, запросы к API, ошибки
  📋 Критерии    — по каким условиям кошелёк попадает в топ
  📤 Файлы       — всё для разбора одним zip
  ⏸ Пауза / ▶️ Включить
Адрес кошелька (0x…) сообщением — его карточка и 🔬 разбор. Управлять может только чат из TELEGRAM_CHAT_ID.
"""
from __future__ import annotations
import logging

from telegram import Update, InlineKeyboardButton as Btn, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes, MessageHandler, filters

from config import settings
from src import reporting, runtime_state as rt, storage, wallets

log = logging.getLogger("telegram")

_app: Application | None = None
TG_TEXT_LIMIT = 4096
TOP_TFS = ("all",) + wallets.TF_ORDER
TF_BTN = {"all": "Все", "5m": "5м", "15m": "15м", "1h": "1ч", "4h": "4ч", "1d": "1д"}


def _fit(text: str) -> str:
    return text if len(text) <= TG_TEXT_LIMIT else text[:TG_TEXT_LIMIT - 2].rstrip() + "\n…"


def _menu(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([list(r) for r in rows if r])


BACK = Btn("◀️ Меню", callback_data="m")


# ------------------------------------------------------------------- экраны ----

def main_text() -> str:
    return wallets.main_text()


def main_markup() -> InlineKeyboardMarkup:
    pause = Btn("⏸ Пауза" if rt.get("scan_on") else "▶️ Включить", callback_data="on")
    return _menu((Btn("🏆 Топ", callback_data="tp"), Btn("⭐ Наблюдение", callback_data="wl")),
                 (Btn("📡 Сканер", callback_data="sc"), Btn("📋 Критерии", callback_data="cr")),
                 (Btn("📤 Файлы", callback_data="fx"), Btn("🔄 Обновить", callback_data="m")),
                 (pause,))


def top_screen(tf: str = "all", page: int = 0, order: str = "t") -> tuple[str, InlineKeyboardMarkup]:
    tf = tf if tf in TOP_TFS else "all"
    order = "pnl" if order == "pnl" else "t"
    page = max(0, page)
    text, rows = wallets.top_text(None if tf == "all" else tf, page, order)
    base = page * wallets.TOP_PER_PAGE if rows and rows[0].get("passed") else 0
    filt = tuple(Btn(("• " if t == tf else "") + TF_BTN[t], callback_data=f"tp:{t}:0:{order}") for t in TOP_TFS)
    nums = [Btn(str(base + i), callback_data=f"w:{r['wallet']}") for i, r in enumerate(rows, 1)]
    total = storage.wx_strat_count(None if tf == "all" else tf)
    nav = []
    if page > 0:
        nav.append(Btn("◀️", callback_data=f"tp:{tf}:{page - 1}:{order}"))
    nav.append(Btn("Сорт: прибыль" if order == "t" else "Сорт: надёжность",
                   callback_data=f"tp:{tf}:0:{'pnl' if order == 't' else 't'}"))
    if (page + 1) * wallets.TOP_PER_PAGE < total:
        nav.append(Btn("▶️", callback_data=f"tp:{tf}:{page + 1}:{order}"))
    return text, _menu(filt[:3], filt[3:], tuple(nums[:4]), tuple(nums[4:8]), tuple(nav), (BACK,))


def wallet_screen(wallet: str, head: str = "") -> tuple[str, InlineKeyboardMarkup]:
    watched = {w["wallet"]: w for w in storage.wx_watch_list()}
    w = watched.get(wallet)
    row1 = [Btn("⭐ Убрать из наблюдения" if w else "⭐ Следить", callback_data=f"wf:{wallet}")]
    if w:
        row1.append(Btn("🔔 Сообщения: вкл" if w["notify"] else "🔕 Сообщения: выкл", callback_data=f"wn:{wallet}"))
    return (head + wallets.wallet_text(wallet),
            _menu(tuple(row1),
                  (Btn("🔬 Разобрать сейчас", callback_data=f"wp:{wallet}"),
                   Btn("📄 Сделки файлом", callback_data=f"we:{wallet}")),
                  (Btn("🔄 Обновить", callback_data=f"w:{wallet}"), Btn("🏆 Топ", callback_data="tp")),
                  (BACK,)))


def watch_screen(head: str = "") -> tuple[str, InlineKeyboardMarkup]:
    rows = [(Btn(f"{'🔔' if w['notify'] else '🔕'} {wallets.short(w['wallet'])}", callback_data=f"w:{w['wallet']}"),)
            for w in storage.wx_watch_list()]
    return head + wallets.watch_text(), _menu(*rows, (Btn("🔄 Обновить", callback_data="wl"), BACK))


def _queue_profile(wallet: str) -> None:
    if wallet not in wallets.profile_queue and wallets.state["profiling"] != wallet:
        wallets.profile_queue.append(wallet)


def toggle_watch(wallet: str) -> str:
    if any(w["wallet"] == wallet for w in storage.wx_watch_list()):
        storage.wx_watch_remove(wallet)
        return "⭐ Убрал из наблюдения.\n\n"
    if len(storage.wx_watch_list()) >= int(settings.WATCH_MAX):
        return f"⚠️ В наблюдении уже {int(settings.WATCH_MAX)} — сначала убери кого-нибудь.\n\n"
    storage.wx_watch_add(wallet)
    if not storage.wx_prof_get(wallet):
        _queue_profile(wallet)
    return "⭐ Добавил в наблюдение: каждая его сделка пойдёт в базу. 🔔 — сообщение на каждый новый вход.\n\n"


def handle_text(text: str) -> tuple[str, InlineKeyboardMarkup]:
    wallet = wallets.find_wallet(text)
    if not wallet:
        return main_text(), main_markup()
    p = storage.wx_prof_get(wallet)
    head = ""
    if not p:
        _queue_profile(wallet)
        head = "🔬 Поставил в очередь на разбор — обнови карточку через минуту-две.\n\n"
    return wallet_screen(wallet, head)


# ---------------------------------------------------------------- кнопки ----

async def handle(data: str) -> tuple[str, InlineKeyboardMarkup]:
    """Нажатие кнопки → (текст, кнопки) экрана."""
    parts = data.split(":")
    cmd = parts[0]
    if cmd == "tp":
        tf = parts[1] if len(parts) > 1 else "all"
        try:
            page = int(parts[2]) if len(parts) > 2 else 0
        except ValueError:
            page = 0
        return top_screen(tf, page, parts[3] if len(parts) > 3 else "t")
    if cmd in ("w", "wf", "wn", "wp", "we") and len(parts) == 2 and wallets.find_wallet(parts[1]) == parts[1]:
        wallet = parts[1]
        head = ""
        if cmd == "wf":
            head = toggle_watch(wallet)
        elif cmd == "wn":
            w = next((x for x in storage.wx_watch_list() if x["wallet"] == wallet), None)
            if w:
                storage.wx_watch_update(wallet, notify=0 if w["notify"] else 1)
                head = ("🔔 Буду присылать каждый его новый вход.\n\n" if not w["notify"]
                        else "🔕 Сообщения выключены (сделки по-прежнему пишу в базу).\n\n")
        elif cmd == "wp":
            if wallets.state["profiling"] == wallet:
                head = "🔬 Уже разбираю — обнови через минуту.\n\n"
            else:
                if wallet in wallets.profile_queue:
                    wallets.profile_queue.remove(wallet)
                wallets.profile_queue.insert(0, wallet)
                head = "🔬 Разберу первым в очереди — обнови карточку через минуту-две.\n\n"
        elif cmd == "we":
            try:
                n = await reporting.send_wallet_file(wallet, send_document)
                head = ("📄 Отправил файл со сделками — перешли его мне.\n\n" if n
                        else "📄 По нему пока нечего выгружать — сначала 🔬 Разобрать.\n\n")
            except Exception as exc:  # noqa: BLE001
                log.warning("Файл кошелька не ушёл: %s", exc)
                head = f"⚠️ Файл не ушёл: {exc}"[:300] + "\n\n"
        return wallet_screen(wallet, head)
    if cmd == "wl":
        return watch_screen()
    if cmd == "sc":
        return wallets.status_text(), _menu((Btn("🔄 Обновить", callback_data="sc"), BACK))
    if cmd == "cr":
        return wallets.criteria_text(), _menu((BACK,))
    if cmd == "fx":
        try:
            n = await reporting.send_scan_files(send_document)
            head = f"📤 Отправил {n} файл(а) — перешли мне, разберём лучших."
        except Exception as exc:  # noqa: BLE001
            log.warning("Файлы не ушли: %s", exc)
            head = f"⚠️ Файлы не ушли: {exc}"[:300]
        return head + "\n\n" + main_text(), main_markup()
    if cmd == "on":
        rt.set("scan_on", not rt.get("scan_on"))
    return main_text(), main_markup()


# --------------------------------------------------------------- телеграм ----

def _owner_chat_id() -> int | None:
    try:
        return int(str(settings.TELEGRAM_CHAT_ID).strip())
    except (TypeError, ValueError):
        return None


def _is_owner(update: Update) -> bool:
    owner = _owner_chat_id()
    if owner is None:
        return True
    chat = getattr(update, "effective_chat", None)
    return chat is not None and getattr(chat, "id", None) == owner


async def _cmd_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    await update.message.reply_text(_fit(main_text()), reply_markup=main_markup())


async def _cmd_top(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    text, markup = top_screen()
    await update.message.reply_text(_fit(text), reply_markup=markup)


async def _cmd_files(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    n = await reporting.send_scan_files(send_document)
    await update.message.reply_text(f"📤 Отправил {n} файл(а).")


async def _on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update) or update.message is None:
        return
    text, markup = handle_text(update.message.text or "")
    await update.message.reply_text(_fit(text), reply_markup=markup)


async def _on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not _is_owner(update):
        return
    text, markup = await handle(query.data or "m")
    try:
        await query.edit_message_text(_fit(text), reply_markup=markup)
    except Exception as exc:  # noqa: BLE001 — «message is not modified» при повторном нажатии
        if "not modified" not in str(exc).lower():
            raise


def build_app() -> Application:
    global _app
    _app = Application.builder().token(settings.TELEGRAM_BOT_TOKEN).build()
    for name in ("start", "menu", "status"):
        _app.add_handler(CommandHandler(name, _cmd_menu))
    _app.add_handler(CommandHandler("top", _cmd_top))
    _app.add_handler(CommandHandler("files", _cmd_files))
    _app.add_handler(CallbackQueryHandler(_on_callback))
    _app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, _on_text))
    return _app


def startup_text() -> str:
    lines = ["🔎 Сканер кошельков запущен (v8.0). Мейкер и реальные заявки выключены — бот ничего не покупает.",
             f"Перебираю закрытые крипто-рынки Up/Down за {wallets.days()} дн: "
             + ", ".join(c.upper() for c in wallets.coins()) + " · "
             + ", ".join(wallets.TF_NAME[t] for t in wallets.tfs())
             + ". Первые кошельки — через час-два, вся история — примерно за сутки (📡 Сканер)."]
    if storage.DB_WAS_NEW:
        lines.append(f"⚠️ База создана заново ({settings.DB_PATH}). Чтобы история не пропадала при каждом деплое, "
                     "подключи постоянный том (Persistent Storage) на /app/data — иначе сканер начинает сначала.")
    lines.append("/menu — управление, /top — лучшие кошельки, /files — файлы. Адрес кошелька сообщением — его разбор.")
    return "\n".join(lines)


async def notify(text: str) -> None:
    if not settings.TELEGRAM_BOT_TOKEN or not settings.TELEGRAM_CHAT_ID or _app is None:
        return
    await _app.bot.send_message(chat_id=settings.TELEGRAM_CHAT_ID, text=_fit(text))


async def send_document(path: str, caption: str | None) -> None:
    if not settings.TELEGRAM_BOT_TOKEN or not settings.TELEGRAM_CHAT_ID or _app is None:
        return
    with open(path, "rb") as f:
        await _app.bot.send_document(chat_id=settings.TELEGRAM_CHAT_ID, document=f, caption=caption,
                                     read_timeout=120, write_timeout=120)
