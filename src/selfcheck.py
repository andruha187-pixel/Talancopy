"""
Самопроверка при старте: все ли файлы бота из одной версии.

В архиве версии лежит MANIFEST.txt — версия и контрольная сумма каждого файла кода. Если при загрузке на GitHub
какой-то файл не обновился (так было с v6.7: storage.py и telegram_ui.py остались от v6.6), бот при старте
напишет в Telegram, какие именно файлы загрузить ещё раз. Нет MANIFEST.txt — проверки нет.
"""
from __future__ import annotations
import hashlib
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _sha(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def read_manifest(root: str = ROOT) -> tuple[str, list[tuple[str, str]]]:
    path = os.path.join(root, "MANIFEST.txt")
    if not os.path.exists(path):
        return "", []
    version, items = "", []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("version "):
                version = line.split(" ", 1)[1].strip()
                continue
            parts = line.split()
            if len(parts) == 2 and len(parts[0]) == 64:
                items.append((parts[0], parts[1]))
    return version, items


def check(root: str = ROOT) -> str:
    """Текст для стартового сообщения: "" — всё совпало (или проверять нечем)."""
    try:
        version, items = read_manifest(root)
        if not items:
            return ""
        bad = []
        for digest, rel in items:
            p = os.path.join(root, rel)
            if not os.path.exists(p) or _sha(p) != digest:
                bad.append(rel)
    except Exception as exc:  # noqa: BLE001 — самопроверка не должна мешать запуску
        return f"⚠️ Самопроверка файлов не удалась: {exc}"
    if not bad:
        return f"✅ Файлы бота — все из версии {version}" if version else ""
    return (f"⚠️ Не все файлы из версии {version or '?'}: {', '.join(bad)} — загрузи их на GitHub ещё раз "
            f"(в ту же папку) и пересобери бота")


def write_manifest(version: str, root: str = ROOT) -> str:
    """Для сборки архива: MANIFEST.txt по config.py и src/*.py."""
    files = ["config.py"] + sorted(os.path.join("src", n) for n in os.listdir(os.path.join(root, "src"))
                                   if n.endswith(".py"))
    lines = [f"version {version}", "# контрольные суммы файлов кода (бот сверяет их при старте)"]
    for rel in files:
        lines.append(f"{_sha(os.path.join(root, rel))}  {rel}")
    path = os.path.join(root, "MANIFEST.txt")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return path
