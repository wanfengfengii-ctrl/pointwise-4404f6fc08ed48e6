"""ridge_spool 的 unittest 回归套件，覆盖业务契约与崩溃安全的关键不变量。

运行：python3 -m unittest discover -s tests
"""

import os
import shutil
import tempfile
import unittest

from ridge_spool import open_store as _open_store, StoreError
from ridge_spool.payloads import make_payload, check_payload


class RidgeSpoolTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.base = tempfile.mkdtemp(prefix="rs_unittest_")
        self.dir = os.path.join(self.base, "store")

    def tearDown(self) -> None:
        shutil.rmtree(self.base, ignore_errors=True)

    def mk_store(self, observe=None):
        """打开存储并注册清理，保证每个测试的文件句柄都被关闭。"""
        store = _open_store(self.dir, observe=observe)
        self.addCleanup(store.close)
        return store


class TestContract(RidgeSpoolTestBase):
    def test_sequence_starts_at_one_and_continuous(self):
        store = self.mk_store()
        store.register("a")
        self.assertEqual(store.append([make_payload(1)]), [1])
        self.assertEqual(store.append([make_payload(2), make_payload(3)]), [2, 3])
        store.close()
        store = self.mk_store()
        self.assertEqual(store.append([make_payload(4)]), [4])
        store.close()

    def test_payload_and_batch_limits(self):
        store = self.mk_store()
        store.register("a")
        with self.assertRaises(ValueError):
            store.append([])
        with self.assertRaises(ValueError):
            store.append([b"z" * 31])
        with self.assertRaises(ValueError):
            store.append([b"z" * 2049])
        with self.assertRaises(ValueError):
            store.append([b"z" * 64] * 65)
        store.append([b"z" * 32])
        store.append([b"z" * 2048])
        store.close()

    def test_out_of_order_ack_isolates_parties(self):
        store = self.mk_store()
        ga = store.register("a")
        gb = store.register("b")
        store.append([make_payload(i) for i in range(1, 7)])
        store.allow_ack("a", ga, [3])  # 先确认第 3 条
        self.assertEqual([q for q, _ in store.read("a", ga, 1, 100)], [1, 2, 4, 5, 6])
        # 其他方的未确认记录不受影响
        self.assertEqual([q for q, _ in store.read("b", gb, 1, 100)], [1, 2, 3, 4, 5, 6])
        # 重复确认成功且幂等
        self.assertEqual(store.allow_ack("a", ga, [3, 3]), 1)
        store.close()

    def test_ack_batch_rejected_atomically(self):
        store = self.mk_store()
        ga = store.register("a")
        store.append([make_payload(i) for i in range(1, 5)])
        with self.assertRaises(ValueError):
            store.allow_ack("a", ga, [1, 9999])  # 合法 + 越界
        bm = store._gens[ga].acks
        self.assertFalse(bm.get(1))  # 批内合法编号也未写入
        with self.assertRaises(ValueError):
            store.allow_ack("a", ga, [0])

    def test_generation_keyerror_and_retire(self):
        store = self.mk_store()
        ga = store.register("a")
        gb = store.register("b")
        with self.assertRaises(KeyError):
            store.read("a", 999, 1, 10)
        with self.assertRaises(KeyError):
            store.read("b", ga, 1, 10)  # 名称与代号不符
        store.retire("b", gb)
        with self.assertRaises(KeyError):
            store.read("b", gb, 1, 10)
        with self.assertRaises(KeyError):
            store.allow_ack("b", gb, [1])

    def test_reregister_only_sees_new_records(self):
        store = self.mk_store()
        old = store.register("v")
        store.append([make_payload(1), make_payload(2)])
        store.retire("v", old)
        new = store.register("v")
        self.assertNotEqual(old, new)
        store.append([make_payload(3)])
        self.assertEqual([q for q, _ in store.read("v", new, 1, 10)], [3])
        with self.assertRaises(ValueError):
            store.allow_ack("v", new, [1])  # 旧编号不属于新订阅

    def test_read_window_limit(self):
        store = self.mk_store()
        ga = store.register("a")
        store.append([make_payload(i) for i in range(1, 10)])
        with self.assertRaises(ValueError):
            store.read("a", ga, 1, 0)
        with self.assertRaises(ValueError):
            store.read("a", ga, 1, 1025)
        rows = store.read("a", ga, 3, 2)
        self.assertEqual([q for q, _ in rows], [3, 4])
        rows = store.read("a", ga, 100, 10)
        self.assertEqual(rows, [])


class TestCompaction(RidgeSpoolTestBase):
    def test_reclaim_needs_all_eligible_parties(self):
        store = self.mk_store()
        ga = store.register("a")
        gb = store.register("b")
        store.append([make_payload(1), make_payload(2)])
        store.allow_ack("a", ga, [1, 2])
        # b 尚未确认：不能回收
        store.compact()
        self.assertEqual(store.stats()["live_records"], 2)
        store.allow_ack("b", gb, [1, 2])
        store.compact()
        self.assertEqual(store.stats()["live_records"], 0)
        store.close()

    def test_retire_counts_as_settlement(self):
        store = self.mk_store()
        ga = store.register("a")
        gb = store.register("b")
        store.append([make_payload(1)])
        store.allow_ack("a", ga, [1])
        store.retire("b", gb)
        store.compact()
        self.assertEqual(store.stats()["live_records"], 0)

    def test_surviving_records_keep_sequence_and_payload(self):
        store = self.mk_store()
        ga = store.register("a")
        gb = store.register("b")
        for i in range(1, 11):
            store.append([make_payload(i)])
        store.allow_ack("a", ga, list(range(1, 6)))
        store.allow_ack("b", gb, list(range(1, 11)))
        store.compact()  # 1..5 回收，6..10 存活
        rows = store.read("a", ga, 1, 100)
        self.assertEqual([q for q, _ in rows], [6, 7, 8, 9, 10])
        self.assertTrue(all(check_payload(q, p) for q, p in rows))
        store.close()
        store = self.mk_store()
        rows = store.read("a", ga, 1, 100)
        self.assertEqual([q for q, _ in rows], [6, 7, 8, 9, 10])
        store.close()


class TestDurability(RidgeSpoolTestBase):
    def test_observe_abort_leaves_no_partial_batch(self):
        def boom(kind):
            raise RuntimeError("pause")

        store = self.mk_store(observe=boom)
        try:
            store.register("a")
            with self.assertRaises(RuntimeError):
                store.append([make_payload(1)])
        finally:
            store.close()
        store = self.mk_store()
        try:
            self.assertEqual(store.stats()["next_seq"], 0)
            # 中断后仍可正常追加
            store.append([make_payload(1)])
            self.assertEqual(store.stats()["next_seq"], 1)
        finally:
            store.close()

    def test_torn_journal_frame_is_discarded(self):
        store = self.mk_store()
        g = store.register("a")
        for i in range(1, 6):
            store.append([make_payload(i)])
        store.close()
        jp = os.path.join(self.dir, "journal.log")
        size = os.path.getsize(jp)
        with open(jp, "r+b") as f:
            f.truncate(size - 5)
        store = self.mk_store()
        self.assertEqual(store.stats()["next_seq"], 4)  # 最后一帧整体丢弃
        rows = store.read("a", g, 1, 100)
        self.assertTrue(all(check_payload(q, p) for q, p in rows))
        store.close()

    def test_reopen_preserves_committed_state(self):
        store = self.mk_store()
        ga = store.register("a")
        store.append([make_payload(1), make_payload(2), make_payload(3)])
        store.allow_ack("a", ga, [2])
        store.close()
        store = self.mk_store()
        self.assertEqual([q for q, _ in store.read("a", ga, 1, 100)], [1, 3])
        self.assertEqual(store.allow_ack("a", ga, [2]), 1)  # 重复确认
        store.close()


if __name__ == "__main__":
    unittest.main()
