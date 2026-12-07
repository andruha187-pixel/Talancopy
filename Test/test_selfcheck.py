"""Самопроверка файлов при старте (MANIFEST.txt)."""
import os
import shutil
import tempfile
import unittest

from src import selfcheck


class TestSelfcheck(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="mk_sc_")
        os.makedirs(os.path.join(self.root, "src"))
        for rel, text in (("config.py", "A = 1\n"), ("src/a.py", "x = 1\n"), ("src/b.py", "y = 2\n")):
            with open(os.path.join(self.root, rel), "w", encoding="utf-8") as f:
                f.write(text)
        self.addCleanup(shutil.rmtree, self.root)

    def test_all_match_then_one_stale(self):
        self.assertEqual(selfcheck.check(self.root), "")                 # нет MANIFEST.txt — не проверяем
        selfcheck.write_manifest("v9.9", self.root)
        self.assertIn("все из версии v9.9", selfcheck.check(self.root))
        with open(os.path.join(self.root, "src/b.py"), "w", encoding="utf-8") as f:
            f.write("y = 'старый'\n")                                    # файл не обновился при загрузке
        os.remove(os.path.join(self.root, "src/a.py"))
        msg = selfcheck.check(self.root)
        self.assertIn("Не все файлы из версии v9.9", msg)
        self.assertIn("src/a.py", msg)
        self.assertIn("src/b.py", msg)
        self.assertNotIn("config.py", msg)


if __name__ == "__main__":
    unittest.main()
