"""Unit tests for the table and the store."""

import os
import tempfile
import unittest

from kvstore.store import Store
from kvstore.table import HashTable


class FakeClock:
    """Controllable clock for expiry tests."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class TableTests(unittest.TestCase):
    def test_put_get_replace_delete(self):
        table = HashTable()
        self.assertTrue(table.put("a", 1))
        self.assertFalse(table.put("a", 2))  # last write wins
        self.assertEqual(table.get("a"), 2)
        self.assertTrue(table.delete("a"))
        self.assertFalse(table.delete("a"))
        self.assertIsNone(table.get("a"))

    def test_resize_keeps_everything(self):
        table = HashTable()
        for i in range(500):
            table.put(f"k{i}", i)
        self.assertEqual(len(table), 500)
        for i in range(500):
            self.assertEqual(table.get(f"k{i}"), i)


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "data.db")
        self.clock = FakeClock()
        self.store = Store(self.path, self.clock)

    def tearDown(self):
        self.store.close()
        self.dir.cleanup()

    def run_cmd(self, text):
        return self.store.execute(text.split())

    def reopen(self):
        self.store.close()
        self.store = Store(self.path, self.clock)

    def test_set_get_overwrite(self):
        self.run_cmd("SET a 1")
        self.run_cmd("SET a 2")
        self.assertEqual(self.run_cmd("GET a"), ["2"])
        self.assertEqual(self.run_cmd("GET nope"), [""])

    def test_del_exists(self):
        self.run_cmd("SET a 1")
        self.assertEqual(self.run_cmd("EXISTS a"), ["1"])
        self.assertEqual(self.run_cmd("DEL a"), ["1"])
        self.assertEqual(self.run_cmd("EXISTS a"), ["0"])

    def test_mset_mget(self):
        self.run_cmd("MSET a 1 b 2")
        self.assertEqual(self.run_cmd("MGET a b c"), ["1", "2", "nil"])

    def test_expire_ttl(self):
        self.run_cmd("SET a 1")
        self.assertEqual(self.run_cmd("TTL a"), ["-1"])
        self.run_cmd("EXPIRE a 10")
        self.assertEqual(self.run_cmd("TTL a"), ["10"])
        self.clock.now += 11
        self.assertEqual(self.run_cmd("GET a"), [""])
        self.assertEqual(self.run_cmd("TTL a"), ["-2"])

    def test_expire_survives_restart(self):
        self.run_cmd("SET a 1")
        self.run_cmd("EXPIRE a 10")
        self.reopen()
        self.assertEqual(self.run_cmd("TTL a"), ["10"])
        self.clock.now += 11
        self.assertEqual(self.run_cmd("GET a"), [""])

    def test_range(self):
        self.run_cmd("MSET a 1 b 2 c 3 d 4")
        self.assertEqual(self.run_cmd("RANGE b c"), ["b", "c", "END"])
        self.assertEqual(self.run_cmd("RANGE x z"), ["END"])

    def test_range_open_bounds(self):
        self.run_cmd("MSET a 1 b 2 c 3 d 4 e 5")
        self.assertEqual(self.store.execute(["RANGE", "", "c"]),
                         ["a", "b", "c", "END"])
        self.assertEqual(self.store.execute(["RANGE", "d", ""]),
                         ["d", "e", "END"])

    def test_transaction_commit_and_abort(self):
        self.run_cmd("SET a 1")
        self.run_cmd("BEGIN")
        self.run_cmd("SET a 2")
        self.run_cmd("ABORT")
        self.assertEqual(self.run_cmd("GET a"), ["1"])
        self.run_cmd("BEGIN")
        self.run_cmd("SET a 3")
        self.run_cmd("COMMIT")
        self.reopen()
        self.assertEqual(self.run_cmd("GET a"), ["3"])

    def test_uncommitted_not_persisted(self):
        self.run_cmd("BEGIN")
        self.run_cmd("SET a 1")
        self.reopen()
        self.assertEqual(self.run_cmd("GET a"), [""])

    def test_hashes(self):
        self.assertEqual(self.run_cmd("HSET h f v"), ["1"])
        self.assertEqual(self.run_cmd("HGET h f"), ["v"])
        self.run_cmd("HSET h g w")
        self.assertEqual(self.run_cmd("HGETALL h"), ["f v", "g w"])
        self.reopen()
        self.assertEqual(self.run_cmd("HGET h g"), ["w"])

    def test_lists(self):
        self.run_cmd("RPUSH l b")
        self.run_cmd("RPUSH l c")
        self.run_cmd("LPUSH l a")
        self.assertEqual(self.run_cmd("LRANGE l 0 -1"), ["a", "b", "c"])
        self.assertEqual(self.run_cmd("LRANGE l 1 1"), ["b"])
        self.reopen()
        self.assertEqual(self.run_cmd("LRANGE l 0 -1"), ["a", "b", "c"])

    def test_list_pop(self):
        self.run_cmd("RPUSH l a")
        self.run_cmd("RPUSH l b")
        self.assertEqual(self.run_cmd("LPOP l"), ["a"])
        self.assertEqual(self.run_cmd("RPOP l"), ["b"])
        self.assertEqual(self.run_cmd("LPOP l"), ["nil"])

    def test_counters(self):
        self.assertEqual(self.run_cmd("INCR n"), ["1"])
        self.assertEqual(self.run_cmd("INCR n"), ["2"])
        self.assertEqual(self.run_cmd("DECR n"), ["1"])
        self.run_cmd("SET s abc")
        self.assertTrue(self.run_cmd("INCR s")[0].startswith("ERR"))

    def test_flushdb_and_persistence(self):
        self.run_cmd("SET a 1")
        self.reopen()
        self.assertEqual(self.run_cmd("GET a"), ["1"])
        self.run_cmd("FLUSHDB")
        self.reopen()
        self.assertEqual(self.run_cmd("GET a"), [""])

    def test_errors(self):
        self.assertTrue(self.run_cmd("BOGUS")[0].startswith("ERR"))
        self.assertTrue(self.run_cmd("GET")[0].startswith("ERR"))
        self.assertTrue(self.run_cmd("COMMIT")[0].startswith("ERR"))


if __name__ == "__main__":
    unittest.main()
