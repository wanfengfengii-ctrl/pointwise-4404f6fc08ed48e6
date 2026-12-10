# ridge_spool

山区站波形摘要的离线计量派发存储。三家离线计量方可以按名订阅、轮流领取
同一批波形摘要并乱序确认；存储在单进程内提供崩溃安全的原子批次与整理回收。

## 安装与依赖

仅使用 Python 3.8+ 标准库，无第三方依赖。在仓库根目录即可导入 `ridge_spool`。

## 公开接口

```python
from ridge_spool import open_store

store = open_store("/path/to/data", observe=None)

# 订阅方管理
gen = store.register("meter-north")          # 返回整数代号，每代订阅都换新代号
store.retire("meter-north", gen)             # 退订；之后可同名重新订阅

# 原子登记：每批 1–64 条，每条 32–2048 字节，序号从 1 起、跨批连续
seqs = store.append([payload_bytes, ...])

# 领取：从 from_seq（含）起按序返回至多 limit（1–1024）条该订阅未确认项
rows = store.read("meter-north", gen, from_seq=1, limit=1024)   # [(seq, payload), ...]

# 乱序确认：可乱序、可重复；非法编号整批拒绝（ValueError）
store.allow_ack("meter-north", gen, [3, 1, 2])

# 整理：回收所有合格接收方均已确认或退订的记录
store.compact()

store.close()
```

代号未知、名称不匹配或已退订时，`read` / `allow_ack` / `retire` 抛 `KeyError`。
新订阅只能领取注册成功之后追加的记录；同名退订后重订得到新代号，旧确认
不影响新订阅。

## 崩溃安全模型

存储目录包含三类文件：

| 文件 | 作用 |
| --- | --- |
| `seg-N.dat` | 只追加的负载段（单段软上限 8 MiB），仅保存已提交批次的负载 |
| `journal.log` | 16 字节定长头 + CRC32 定帧的 WAL，每帧 fsync 后才算提交 |
| `manifest.bin` | 紧凑二进制快照（序号索引、各代号确认位图、epoch、日志套用偏移） |

- **批次原子性**：负载先写段，日志 APPEND 帧 fsync 成功才向调用方返回。
  进程在帧提交前终止时，段内孤儿字节在重开时按日志重放结果截断，整批
  全有或全无；日志末尾的撕裂帧（短写/CRC 不符）重开时整帧丢弃。
- **已确认必兑现**：登记、确认、退订都以独立 WAL 帧落盘并 fsync。
- **整理安全**：新段先原子改名到位，再发布新清单，最后按 epoch 轮换日志。
  整理停在任意半写时点，重开后都能继续 `append` / `allow_ack` / `compact`。
- **回收条件**：一条记录只有在所有对其有资格的接收方都已确认或退订后，
  才会被整理回收。

`open_store(path, observe=callback)` 的可选回调在 `append`、`ack`、
`compact` 的可暂停时点被调用（参数为 `"append"` / `"ack"` / `"compact"`），
可用于故障注入或限流；回调内抛异常不会破坏存储一致性。

## 本地核验与演示

```bash
# 功能契约 + 子进程 SIGKILL 崩溃恢复 + 20 万条规模/RSS/目录体积核验
python3 -m ridge_spool verify
python3 -m ridge_spool verify --quick          # 2 万条快速回归

# 业务演示：订阅、乱序确认、退订重订、整理半写崩溃重开、整理回收
python3 -m ridge_spool demo
python3 -m ridge_spool demo --quick

# unittest 回归套件
python3 -m unittest discover -s tests
```

规模核验的硬性指标：固定种子生成 20 万条 1024 字节摘要，输入准备好后
单进程 RSS 峰值 < 96 MiB；三方清完并整理后目录 ≤ 16 MiB；每方未清
（已领取未确认）至多 2048 条。

## 目录布局

```
ridge_spool/
  __init__.py            公开导出
  store.py               存储引擎（WAL + 分段 + 清单快照 + 整理）
  payloads.py            固定种子的确定性 1024 字节摘要生成器
  harness_verifier.py    verify 入口实现
  harness_demo.py        demo 入口实现
  harness_worker.py      崩溃注入子进程
tests/
  test_ridge_spool.py    unittest 回归
```
