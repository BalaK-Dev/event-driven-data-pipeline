import unittest,sqlite3
from consumer import setup,apply
class TestEvents(unittest.TestCase):
    def test_duplicate(self):
        db=sqlite3.connect(":memory:")
        setup(db)
        for _ in range(2):apply(db,{"id":"1","kind":"click"})
        self.assertEqual(db.execute("SELECT total FROM counts").fetchone()[0],1)
