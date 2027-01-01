import unittest
import os
import sqlite3
from kcc20_archive import append, open_archive, read_page
from kcc20_health import issues


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.db = open_archive(":memory:", "test", "a", 1024**2)
        self.addCleanup(self.db.close)
        self.page = dict(addedChainBlockHashes=["b"], removedChainBlockHashes=[],
                         chainBlockAcceptedTransactions=[dict(chainBlockHeader=dict(hash="b", daaScore=2),
                                                              acceptedTransactions=[])])

    def test_round_trip_and_atomic_cursor(self):
        append(self.db, "a", self.page, 4, 1, 10)
        self.assertEqual(read_page(self.db, 1), self.page)
        with self.assertRaises(ValueError):
            append(self.db, "a", self.page, 5, 2, 10)
        self.assertEqual(self.db.execute("SELECT count(*) FROM pages").fetchone()[0], 1)
        self.db.execute("UPDATE pages SET body=x'01'")
        with self.assertRaises(ValueError):
            read_page(self.db, 1)

    def test_gap_rejected(self):
        self.page["addedChainBlockHashes"] = []
        with self.assertRaises(ValueError):
            append(self.db, "a", self.page, 5, 1, 10)
        self.assertEqual(self.db.execute("SELECT cursor FROM checkpoint").fetchone()[0], "a")

    def test_retention(self):
        append(self.db, "a", self.page, 4, 1, 10)
        self.page["addedChainBlockHashes"] = ["c"]
        self.page["chainBlockAcceptedTransactions"][0]["chainBlockHeader"]["hash"] = "c"
        append(self.db, "b", self.page, 5, 12, 10)
        self.assertEqual(self.db.execute("SELECT start_hash FROM pages").fetchall(), [("b",)])

    def test_space_reclaimed_before_retry(self):
        db = open_archive(":memory:", "test", "a", 40960)
        self.addCleanup(db.close)
        self.page["data"] = os.urandom(9000).hex()
        append(db, "a", self.page, 4, 1, 5)
        with self.assertRaises(sqlite3.OperationalError):
            append(db, "b", self.page, 4, 2, 5)
        append(db, "b", self.page, 4, 100, 5)
        self.assertEqual(db.execute("SELECT count(*) FROM pages").fetchone()[0], 1)

    def test_alerts(self):
        state = dict(lag=15, age=2, used=50, degraded=False, network_id="test")
        archive = dict(network="test", last_poll=999, last_block=998, tip=110, last_daa=100, fraction=0.5)
        self.assertFalse(issues(state, archive, 1000, 100))
        for key, value in [("lag", None), ("lag", 1201), ("age", 181), ("degraded", True), ("used", 75)]:
            self.assertTrue(issues(dict(state, **{key: value}), archive, 1000, 100))
        for key, value in [("last_poll", 0), ("fraction", 0.8), ("last_block", 0), ("network", "wrong")]:
            self.assertTrue(issues(state, dict(archive, **{key: value}), 1000, 100))
