"""故障注入 worker：在独立子进程里打开存储，命中指定可暂停时点后硬终止。

用法：
    python -m ridge_spool.harness_worker <store_dir> <phase> <n>

phase = append | ack | compact1 | compact2
进程在第 n 次（从 1 起）命中对应 observe 时点时以 SIGKILL 退出，
模拟"任意批次/整理只写部分就终止进程"。退出码 137 (128+9) 表示命中。
"""

import os
import signal
import sys

from .store import open_store
from .payloads import make_payload


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    store_dir, phase, nth = argv[0], argv[1], int(argv[2])
    counts = {"append": 0, "ack": 0, "compact": 0}

    def observe(kind: str) -> None:
        counts[kind] = counts.get(kind, 0) + 1
        if phase.startswith("compact"):
            want = 1 if phase == "compact1" else 2
            if kind == "compact" and counts[kind] == want:
                os.kill(os.getpid(), signal.SIGKILL)
        elif kind == phase and counts[kind] == nth:
            # append 每批有两个时点；nth 为偶数时命中"负载已落段、
            # 日志未提交"窗口，专门制造段内孤儿字节
            os.kill(os.getpid(), signal.SIGKILL)

    store = open_store(store_dir, observe=observe)
    ga = store.register("alpha")
    gb = store.register("beta")

    if phase == "append":
        # 多批次追加，前 nth-1 个时点已成功，命中第 nth 个时点时被杀。
        # 负载内嵌序号与存储序号保持一致，便于重开后逐字节校验。
        seq = 1
        for _ in range(1, 8):
            store.append([make_payload(seq + k) for k in range(4)])
            seq += 4
    elif phase == "ack":
        seq = 1
        for _ in range(8):
            store.append([make_payload(seq + k) for k in range(4)])
            seq += 4
        for first in range(1, 32, 4):
            store.allow_ack("alpha", ga, list(range(first, first + 4)))
    else:  # compact1 / compact2
        seq = 1
        for _ in range(6):
            store.append([make_payload(seq + k) for k in range(4)])
            seq += 4
        store.allow_ack("alpha", ga, list(range(1, 25)))
        store.allow_ack("beta", gb, list(range(1, 25)))
        store.retire("beta", gb)
        store.compact()  # 内部两个 compact 时点之一被杀

    store.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
