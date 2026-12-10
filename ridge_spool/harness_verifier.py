"""本地核验：功能契约、崩溃恢复、规模与资源上限。

入口：python3 -m ridge_spool verify [--quick] [--payload-count N]
"""

import os
import resource
import shutil
import subprocess
import sys
import tempfile
import time

from .store import open_store
from .payloads import make_payload, check_payload

PARTIES = ("meter-north", "meter-south", "meter-west")
RSS_LIMIT_MIB = 96
DIR_LIMIT_MIB = 16
MAX_OUTSTANDING = 2048
DEFAULT_COUNT = 200_000
QUICK_COUNT = 20_000


# ------------------------------------------------------------ 小工具

def _rss_mib() -> float:
    # ru_maxrss 在 Linux 上单位为 KiB
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def _dir_size(path: str) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def _expect_raises(exc, fn, label: str) -> None:
    try:
        fn()
    except exc:
        return
    raise AssertionError(f"应当抛出 {exc.__name__}：{label}")


# ------------------------------------------------------------ 一、功能契约

def test_contract(base: str) -> None:
    d = os.path.join(base, "contract")
    os.makedirs(d, exist_ok=True)
    store = open_store(d)

    # 序号从 1 起、跨批连续
    gens = {p: store.register(p) for p in PARTIES}
    assert gens["meter-north"] == 1 and len(set(gens.values())) == 3
    first = store.append([make_payload(1), make_payload(2)])
    assert first == [1, 2]
    more = store.append([make_payload(3)])
    assert more == [3]

    # 入参边界
    _expect_raises(ValueError, lambda: store.append([]), "空批次")
    _expect_raises(ValueError, lambda: store.append([b"x" * 31]), "负载过短")
    _expect_raises(ValueError, lambda: store.append([b"x" * 2049]), "负载过长")
    _expect_raises(ValueError, lambda: store.append([b"x" * 64] * 65), "批次超 64")
    assert store.append([b"x" * 32]) and store.append([b"y" * 2048])
    edge_short = 4
    edge_long = 5
    _expect_raises(ValueError, lambda: store.read(PARTIES[0], gens[PARTIES[0]], 1, 0), "limit=0")
    _expect_raises(ValueError, lambda: store.read(PARTIES[0], gens[PARTIES[0]], 1, 1025), "limit>1024")
    _expect_raises(ValueError, lambda: store.read(PARTIES[0], gens[PARTIES[0]], 0, 10), "from_seq=0")

    # 乱序确认：先确认第 3 条，不影响 1/2 与其他方
    assert store.allow_ack(PARTIES[0], gens[PARTIES[0]], [3]) == 1
    north = store.read(PARTIES[0], gens[PARTIES[0]], 1, 1024)
    south = store.read(PARTIES[1], gens[PARTIES[1]], 1, 1024)
    assert [q for q, _ in north][:3] == [1, 2, 4], north[:3]
    assert [q for q, _ in south][:3] == [1, 2, 3], south[:3]
    # 标准负载按确定性复算校验；边界负载校验其专属内容
    for q, p in north:
        if q == edge_short:
            assert p == b"x" * 32
        elif q == edge_long:
            assert p == b"y" * 2048
        else:
            assert check_payload(q, p)

    # 重复确认成功
    assert store.allow_ack(PARTIES[0], gens[PARTIES[0]], [3, 3, 3]) == 1

    # 未知/越界/不属于本订阅的编号整批拒绝，且不写入任何确认
    before = store.stats()
    _expect_raises(ValueError, lambda: store.allow_ack(PARTIES[0], gens[PARTIES[0]], [1, 999_999]), "越界整批")
    _expect_raises(ValueError, lambda: store.allow_ack(PARTIES[0], gens[PARTIES[0]], [2, 999_999]), "合法+越界混合整批")
    assert store.stats() == before
    # 整批拒绝后，批内的合法编号仍未确认
    assert all(not store._gens[gens[PARTIES[0]]].acks.get(q) for q in (1, 2))

    # 代号校验：未知代号、名称不匹配、退订代号均 KeyError
    _expect_raises(KeyError, lambda: store.read(PARTIES[0], 999, 1, 10), "未知代号")
    _expect_raises(KeyError, lambda: store.read(PARTIES[1], gens[PARTIES[0]], 1, 10), "名称不符")
    store.retire(PARTIES[2], gens[PARTIES[2]])
    _expect_raises(KeyError, lambda: store.read(PARTIES[2], gens[PARTIES[2]], 1, 10), "退订代号 read")
    _expect_raises(KeyError, lambda: store.allow_ack(PARTIES[2], gens[PARTIES[2]], [1]), "退订代号 ack")

    # 同名重订：新代号、只领注册后的记录、旧确认不影响新订阅
    new_gen = store.register(PARTIES[2])
    assert new_gen != gens[PARTIES[2]]
    (nseq,) = store.append([make_payload(50)])
    got = store.read(PARTIES[2], new_gen, 1, 10)
    assert [q for q, _ in got] == [nseq]
    _expect_raises(ValueError, lambda: store.allow_ack(PARTIES[2], new_gen, [1]), "新代号不能确认旧编号")
    assert store.allow_ack(PARTIES[2], new_gen, [nseq]) == 1

    # read 的 from_seq/limit 窗口语义
    tail_seqs = store.append([make_payload(51), make_payload(52), make_payload(53)])
    # south 从未确认：从 tail 首序号的前一号起取 2 条
    window = store.read(PARTIES[1], gens[PARTIES[1]], tail_seqs[0] - 1, 2)
    assert [q for q, _ in window] == [tail_seqs[0] - 1, tail_seqs[0]], window
    # north 已确认 3：from_seq=2 起取 2 条未确认项，越过 3 得到 2、4
    window_n = store.read(PARTIES[0], gens[PARTIES[0]], 2, 2)
    assert [q for q, _ in window_n] == [2, 4], window_n
    # from_seq 落在尾部仍能取到后续未确认项
    window_tail = store.read(PARTIES[1], gens[PARTIES[1]], tail_seqs[0], 1024)
    assert [q for q, _ in window_tail] == tail_seqs, window_tail
    store.close()

    # 重开后所有已成功的登记/确认/退订均兑现
    store = open_store(d)
    assert store.read(PARTIES[0], gens[PARTIES[0]], 1, 1024)[0][0] == 1
    _expect_raises(KeyError, lambda: store.read(PARTIES[2], gens[PARTIES[2]], 1, 1), "退订持久化")
    assert store.allow_ack(PARTIES[0], gens[PARTIES[0]], [3]) == 1  # 重复确认仍成功
    store.close()
    print(f"  [1/3] 功能契约通过（{_dir_size(d)} 字节）")


# ------------------------------------------------------------ 二、崩溃恢复

def _run_worker(store_dir: str, phase: str, nth: int) -> int:
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    code = (
        "import sys; sys.path.insert(0, %r); "
        "from ridge_spool.harness_worker import main; sys.exit(main([%r, %r, %r]))"
        % (repo_root, store_dir, phase, nth)
    )
    proc = subprocess.run(
        [sys.executable, "-I", "-c", code],
        cwd=tempfile.gettempdir(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return proc.returncode


def test_crash_recovery(base: str) -> None:
    for phase in ("append", "ack", "compact1", "compact2"):
        d = os.path.join(base, f"crash-{phase}")
        os.makedirs(d, exist_ok=True)
        # append 在第 4 个时点（第 2 批负载已落段、日志未提交）被杀，
        # 制造段内孤儿字节；ack 在第 3 个时点（第 2 次确认前）被杀。
        if phase == "append":
            nth = 4
            expect_seqs = 4      # 仅第 1 批 4 条存活，第 2 批整体回滚
        elif phase == "ack":
            nth = 3
            expect_seqs = None
        else:
            nth = 1
            expect_seqs = None
        rc = _run_worker(d, phase, nth)
        # Python 子进程被信号终止时 returncode 为负信号号（SIGKILL -> -9）
        assert rc == -9, f"{phase} 故障注入未命中（rc={rc}）"

        # 重开必须成功且可继续追加/确认/整理
        store = open_store(d)
        # 所有已 fsync 的 append 批次仍在；被 SIGKILL 打断的批次整体不存在
        seqs_before = store.stats()["next_seq"]
        assert seqs_before % 4 == 0, f"{phase}: 批次原子性被破坏，next_seq={seqs_before}"
        if expect_seqs is not None:
            assert seqs_before == expect_seqs, (
                f"{phase}: 期望留存 {expect_seqs} 条，实际 {seqs_before}（孤儿未截断或批次撕裂）"
            )
        # 段内不存在越界孤儿字节：每个存活序号都能完整读回
        for gen_state in store._gens.values():
            if gen_state.retired:
                continue
            rows = store.read(gen_state.name, gen_state.generation, 1, 1024)
            for q, p in rows:
                assert check_payload(q, p), f"{phase}: 序号 {q} 负载损坏"

        # 重开后追加仍是连续序号，确认与整理正常
        cont = store.append([make_payload(900 + k) for k in range(3)])
        assert cont == list(range(seqs_before + 1, seqs_before + 4))
        for gen_state in list(store._gens.values()):
            if not gen_state.retired:
                ids = [q for q, _ in store.read(gen_state.name, gen_state.generation, 1, 1024)]
                if ids:
                    store.allow_ack(gen_state.name, gen_state.generation, ids[: min(8, len(ids))])
        store.compact()
        store.close()

        # 再重开一次，确认恢复后状态稳定
        store = open_store(d)
        assert store.stats()["next_seq"] == seqs_before + 3
        store.close()
        print(f"  [2/3] 崩溃恢复 {phase} 通过（留存 {seqs_before} 条，目录 {_dir_size(d)} 字节）")

    # 日志撕裂尾帧：手工截断最后若干字节，模拟帧写一半
    d = os.path.join(base, "crash-torn")
    os.makedirs(d, exist_ok=True)
    store = open_store(d)
    g = store.register("solo")
    total = 12
    for i in range(1, total + 1):
        store.append([make_payload(i)])  # 每批单条，共 12 个 APPEND 帧
    store.close()
    jp = os.path.join(d, "journal.log")
    size = os.path.getsize(jp)
    with open(jp, "r+b") as f:
        f.truncate(size - 7)  # 砍掉最后一帧的一部分
    store = open_store(d)  # 不应抛异常
    recovered = store.stats()["next_seq"]
    assert recovered == total - 1, f"撕裂帧应整帧丢弃，期望 {total - 1}，实际 {recovered}"
    rows = store.read("solo", g, 1, 1024)
    assert [q for q, _ in rows] == list(range(1, total))
    assert all(check_payload(q, p) for q, p in rows)
    # 截断后仍可追加，序号连续
    (new_seq,) = store.append([make_payload(99)])
    assert new_seq == total
    store.close()
    print("  [2/3] 日志撕裂尾帧恢复通过")


# ------------------------------------------------------------ 三、规模与资源

def test_scale(base: str, count: int) -> None:
    d = os.path.join(base, "scale")
    os.makedirs(d, exist_ok=True)
    t0 = time.time()
    store = open_store(d)
    gens = {p: store.register(p) for p in PARTIES}

    # 1) 流式追加 count 条，每批 64；负载随用随生成、不常驻
    written = 0
    batch_no = 0
    while written < count:
        n = min(64, count - written)
        store.append([make_payload(written + k + 1) for k in range(n)])
        written += n
        batch_no += 1
    assert store.stats()["next_seq"] == count
    rss_after_input = _rss_mib()
    assert rss_after_input < RSS_LIMIT_MIB, f"输入准备后 RSS {rss_after_input:.1f} MiB 超限"
    print(f"  [3/3] 追加 {count} 条 / {batch_no} 批，RSS={rss_after_input:.1f} MiB")

    # 2) 三方轮流领取，每方未清 <= 2048，乱序确认；中途整理一次
    held = {p: 0 for p in PARTIES}
    cursor = {p: 1 for p in PARTIES}
    total_acked = {p: 0 for p in PARTIES}
    mid_compact_done = False
    peak_held = 0

    while total_acked["meter-north"] < count:
        for p in PARTIES:
            g = gens[p]
            want = min(1024, MAX_OUTSTANDING - held[p])
            if want <= 0:
                continue
            rows = store.read(p, g, cursor[p], want)
            if not rows:
                continue
            ids = [q for q, _ in rows]
            # 全量校验负载内容（确定性复算），读完即释放
            for q, payload in rows:
                assert check_payload(q, payload), f"{p} 序号 {q} 负载不符"
            held[p] += len(ids)
            peak_held = max(peak_held, held[p])
            cursor[p] = ids[-1] + 1
            # 乱序确认：批次内随机洗牌，验证不要求按序
            shuffled = ids[:]
            # 固定种子洗牌，结果可复现
            seed = 17 + batch_no + ids[0]
            for i in range(len(shuffled) - 1, 0, -1):
                j = (seed * (i + 3)) % (i + 1)
                shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
            store.allow_ack(p, g, shuffled)
            held[p] -= len(ids)
            total_acked[p] += len(ids)
        if not mid_compact_done and total_acked["meter-north"] > count // 2:
            store.compact()  # 中途整理：未清记录必须原样保留
            mid_compact_done = True

    assert peak_held <= MAX_OUTSTANDING, f"未清峰值 {peak_held} 超过 {MAX_OUTSTANDING}"
    for p in PARTIES:
        assert total_acked[p] == count
        assert store.read(p, gens[p], 1, 1024) == []
    rss_after_drain = _rss_mib()

    # 3) 全部清完并整理
    store.compact()
    assert store.stats()["live_records"] == 0
    store.close()
    store = open_store(d)  # 整理后重开稳定
    assert store.stats()["live_records"] == 0
    store.compact()
    store.close()

    dir_bytes = _dir_size(d)
    elapsed = time.time() - t0
    assert dir_bytes <= DIR_LIMIT_MIB * 1024 * 1024, f"目录 {dir_bytes} 字节超过 {DIR_LIMIT_MIB} MiB"
    peak_rss = _rss_mib()
    assert peak_rss < RSS_LIMIT_MIB, f"RSS 峰值 {peak_rss:.1f} MiB 超限"
    print(
        f"  [3/3] 三方清完并整理：未清峰值={peak_held}，"
        f"目录={dir_bytes / 1024 / 1024:.2f} MiB，"
        f"RSS 峰值={peak_rss:.1f} MiB（ drain 后 {rss_after_drain:.1f}），耗时 {elapsed:.1f}s"
    )


# ------------------------------------------------------------ 主入口

def run_verify(quick: bool = False, count: int = None, workdir: str = None) -> int:
    count = count or (QUICK_COUNT if quick else DEFAULT_COUNT)
    base = workdir or tempfile.mkdtemp(prefix="ridge_spool_verify_")
    os.makedirs(base, exist_ok=True)
    created_temp = workdir is None
    print(f"ridge_spool 核验开始（规模 {count} 条，目录 {base}）")
    try:
        test_contract(base)
        test_crash_recovery(base)
        test_scale(base, count)
    except AssertionError as exc:
        print(f"核验失败：{exc}", file=sys.stderr)
        return 1
    finally:
        if created_temp:
            shutil.rmtree(base, ignore_errors=True)
    print("全部核验通过 ✔")
    return 0
