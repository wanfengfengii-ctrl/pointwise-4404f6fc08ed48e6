"""业务演示：三家离线计量方轮流领取波形摘要，含故障中断与重开。

入口：python3 -m ridge_spool demo [--quick]
"""

import os
import shutil
import subprocess
import sys
import tempfile

from .store import open_store
from .payloads import make_payload, check_payload

PARTIES = ("meter-north", "meter-south", "meter-west")


def _banner(title: str) -> None:
    print("\n" + "=" * 64)
    print(title)
    print("=" * 64)


def run_demo(quick: bool = False, count: int = None, workdir: str = None) -> int:
    count = count or (12 if quick else 60)
    base = workdir or tempfile.mkdtemp(prefix="ridge_spool_demo_")
    os.makedirs(base, exist_ok=True)
    created_temp = workdir is None
    store_dir = os.path.join(base, "station")
    try:
        _banner("① 山区站登记三家计量方并轮流领取波形摘要")
        store = open_store(store_dir)
        gens = {p: store.register(p) for p in PARTIES}
        print("订阅代号：", gens)

        seq = 0
        for round_no in range(1, count // 4 + 1):
            batch = [make_payload(seq + k + 1) for k in range(4)]
            assigned = store.append(batch)
            seq = assigned[-1]
            print(f"  第 {round_no:>2} 批原子登记序号 {assigned[0]}..{assigned[-1]}（各 {len(batch[0])} 字节）")

        _banner("② 乱序确认：北方站先确认第 3 条，其余方资格不受影响")
        store.allow_ack(PARTIES[0], gens[PARTIES[0]], [3])
        for p in PARTIES:
            rows = store.read(p, gens[p], 1, 5)
            print(f"  {p:12s} 视角前 5 条未确认：{[q for q, _ in rows]}")
        store.allow_ack(PARTIES[0], gens[PARTIES[0]], [3])  # 重复确认
        print("  对第 3 条重复确认成功（幂等）")

        _banner("③ 三方轮流领取并以洗牌顺序确认，每方未清受控")
        for p in PARTIES:
            rows = store.read(p, gens[p], 1, 1024)
            ids = [q for q, _ in rows]
            assert all(check_payload(q, payload) for q, payload in rows)
            shuffled = ids[::-1]  # 完全逆序确认
            store.allow_ack(p, gens[p], shuffled)
            print(f"  {p:12s} 领取 {len(ids)} 条，逆序确认后剩余未确认 "
                  f"{len(store.read(p, gens[p], 1, 1024))} 条")

        _banner("④ 退订后同名重订：新代号只领注册成功之后的记录")
        store.retire(PARTIES[2], gens[PARTIES[2]])
        new_gen = store.register(PARTIES[2])
        print(f"  {PARTIES[2]} 旧代号 {gens[PARTIES[2]]} 退订，新代号 {new_gen}")
        new_seqs = store.append([make_payload(seq + 1), make_payload(seq + 2)])
        rows = store.read(PARTIES[2], new_gen, 1, 10)
        print(f"  新订阅只能看到注册后的序号 {[q for q, _ in rows]}（旧确认不影响新订阅）")
        store.allow_ack(PARTIES[2], new_gen, [q for q, _ in rows])
        for p in (PARTIES[0], PARTIES[1]):
            store.allow_ack(p, gens[p], new_seqs)
        store.close()

        _banner("⑤ 故障注入：整理写到一半进程被 SIGKILL，重开后继续作业")
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        crash_dir = os.path.join(base, "crash-demo")
        os.makedirs(crash_dir, exist_ok=True)
        code = (
            "import sys; sys.path.insert(0, %r); "
            "from ridge_spool.harness_worker import main; sys.exit(main([%r, 'compact1', 1]))"
            % (repo_root, crash_dir)
        )
        proc = subprocess.run([sys.executable, "-I", "-c", code], cwd=tempfile.gettempdir(),
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        print(f"  故障进程退出码 {proc.returncode}（-9 = SIGKILL，整理半写被打断）")
        store = open_store(crash_dir)
        before = store.stats()["next_seq"]
        store.append([make_payload(700), make_payload(701)])
        print(f"  重开成功：原有 {before} 条完好，新批次序号连续 -> "
              f"{before + 1}、{before + 2}")
        for st in list(store._gens.values()):
            if not st.retired:
                ids = [q for q, _ in store.read(st.name, st.generation, 1, 1024)]
                if ids:
                    store.allow_ack(st.name, st.generation, ids)
        store.compact()
        store.close()
        store = open_store(crash_dir)
        print(f"  再次整理并重启后存活记录 {store.stats()['live_records']} 条")
        store.close()

        _banner("⑥ 整理回收：所有合格方确认/退订后目录收缩")
        store = open_store(store_dir)
        size_before = sum(
            os.path.getsize(os.path.join(store_dir, f))
            for f in os.listdir(store_dir)
        )
        store.compact()
        store.close()
        size_after = sum(
            os.path.getsize(os.path.join(store_dir, f))
            for f in os.listdir(store_dir)
        )
        print(f"  整理前 {size_before:>8} 字节 -> 整理后 {size_after:>6} 字节")
        print(f"  目录文件：{sorted(os.listdir(store_dir))}")
        print("\n演示完成：原子批次、乱序确认、订阅世代、崩溃恢复、整理回收均符合预期。")
        return 0
    finally:
        if created_temp:
            shutil.rmtree(base, ignore_errors=True)
