"""ridge_spool —— 山区站波形摘要离线计量派发存储。

崩溃安全模型
------------
三种持久文件：

* ``seg-N.dat``  只追加的负载段，只保存已经通过日志提交的批次负载；
  批次提交前进程被杀掉留下的尾部孤儿字节，重开时按日志重放结果截断。
* ``journal.log``  定长 16 字节头 + CRC32 定帧的 WAL。每帧 fsync 后才向
  调用方返回成功，因此"已返回成功的登记/确认/退订/追加"一定落盘。
  末尾的撕裂帧（短写或 CRC 不符）在重开时被截断，对应批次整体未提交。
* ``manifest.bin``  紧凑二进制快照（序号索引、各订阅代号的确认位图、
  当前 epoch、日志已套用偏移），tmp + 原子 rename 发布。

整理（compact）会把存活负载复制到新段、写新清单，并把日志轮换到新
epoch；新清单原子发布前，旧清单 + 旧日志始终自洽，因此整理停在任意
半写时点，重开后都能继续 append / allow_ack / compact。
"""

from __future__ import annotations

import os
import struct
import zlib
from array import array as array_module
from typing import Callable, Dict, List, Optional, Sequence, Tuple

__all__ = ["open_store", "StoreError"]

# ---------------------------------------------------------------- 常量

_MAGIC_JOURNAL = 0x52534A31  # RSJ1
_MAGIC_MANIFEST = 0x52534D31  # RSM1
SEG_CAP = 8 * 1024 * 1024  # 单个负载段的软上限

_F_HEADER = 0
_F_REGISTER = 1
_F_RETIRE = 2
_F_APPEND = 3
_F_ACK = 4

_FH = struct.Struct(">IIB3xI")  # magic, frame_len(含头), type, 3B pad, crc32 (16 字节)
_HEADER_FRAME_LEN = _FH.size + 4  # 日志头帧 = 16 字节帧头 + 4 字节 epoch 体
assert _FH.size == 16

_NO_SEG = 0xFFFFFFFF


class StoreError(RuntimeError):
    """存储文件损坏或状态不可恢复。"""


# ---------------------------------------------------------------- 位图


class _Bitmap:
    """简单的字节位图，seq 从 1 开始，bit(seq-1) 置位表示已确认。"""

    __slots__ = ("data",)

    def __init__(self, data: Optional[bytearray] = None) -> None:
        self.data = bytearray() if data is None else bytearray(data)

    def set(self, seq: int) -> bool:
        """置位；返回该位之前是否已置位（True 表示重复确认）。"""
        bit = seq - 1
        need = bit >> 3
        if need >= len(self.data):
            self.data.extend(b"\x00" * (need + 1 - len(self.data)))
        byte = 1 << (bit & 7)
        existed = self.data[need] & byte
        self.data[need] |= byte
        return bool(existed)

    def get(self, seq: int) -> bool:
        bit = seq - 1
        i = bit >> 3
        return i < len(self.data) and bool(self.data[i] & (1 << (bit & 7)))

    def size(self) -> int:
        return len(self.data)


class _GenState:
    """一次订阅（同一名称的每一代各占一个对象）。"""

    __slots__ = ("generation", "name", "start_seq", "retired", "acks", "frontier")

    def __init__(
        self,
        generation: int,
        name: str,
        start_seq: int,
        retired: bool = False,
        acks: Optional[_Bitmap] = None,
    ) -> None:
        self.generation = generation
        self.name = name
        self.start_seq = start_seq
        self.retired = retired
        self.acks = _Bitmap() if acks is None else acks
        self.frontier = start_seq  # 尚未确认的最小序号下界（仅提示用）


# ---------------------------------------------------------------- 帧读写


def _frame(ftype: int, body: bytes) -> bytes:
    crc = zlib.crc32(struct.pack(">B", ftype) + body) & 0xFFFFFFFF
    return _FH.pack(_MAGIC_JOURNAL, _FH.size + len(body), ftype, crc) + body


def _read_frames(path: str) -> List[Tuple[int, bytes]]:
    """读取日志的完整帧；末尾不完整/CRC 不符的撕裂帧被丢弃。

    返回 (帧列表, 有效字节长度)，调用方负责把文件截断到该长度。
    """
    try:
        with open(path, "rb") as f:
            blob = f.read()
    except FileNotFoundError:
        return [], 0
    frames: List[Tuple[int, bytes]] = []
    pos = 0
    n = len(blob)
    while n - pos >= _FH.size:
        magic, flen, ftype, crc = _FH.unpack_from(blob, pos)
        if magic != _MAGIC_JOURNAL or flen < _FH.size or pos + flen > n:
            break  # 撕裂头或跨到文件尾的半截帧
        body = blob[pos + _FH.size : pos + flen]
        if zlib.crc32(struct.pack(">B", ftype) + body) & 0xFFFFFFFF != crc:
            break  # 撕裂体
        frames.append((ftype, body))
        pos += flen
    return frames, pos


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# ---------------------------------------------------------------- 存储主体


class Store:
    """通过 :func:`open_store` 打开，不要直接实例化。"""

    def __init__(self, path: str, observe: Optional[Callable[[str], None]] = None) -> None:
        self._dir = os.path.abspath(path)
        self._observe = observe
        self._closed = False

        self._next_seq = 1
        self._next_gen = 1
        self._next_seg = 1
        self._epoch = 1
        self._applied = 0  # 当前 epoch 日志已纳入清单的字节偏移

        # 序号（1 起）按下标 0 排列；被整理回收的位置写 _NO_SEG / 0
        self._seg_of = array_module("I")  # uint32 段号，_NO_SEG 表示已回收        self._off_of = array_module("Q")  # uint64 段内偏移
        self._len_of = array_module("I")  # uint32 负载长度

        self._gens: Dict[int, _GenState] = {}          # generation -> 状态
        self._active_name: Dict[str, int] = {}          # 名称 -> 当前 generation
        self._seg_meta: Dict[int, int] = {}             # 段号 -> 段内有效长度
        self._active_seg: Optional[int] = None
        self._last_append_seg: Optional[int] = None     # 重放中最后一个 append 段
        self._seg_fh = None
        self._journal_fh = None
        self._read_fhs: Dict[int, object] = {}

        os.makedirs(self._dir, exist_ok=True)
        self._open_or_init()

    # ------------------------------------------------------------ 打开

    def _seg_path(self, seg_id: int) -> str:
        return os.path.join(self._dir, f"seg-{seg_id}.dat")

    def _journal_path(self) -> str:
        return os.path.join(self._dir, "journal.log")

    def _manifest_path(self) -> str:
        return os.path.join(self._dir, "manifest.bin")

    def _open_or_init(self) -> None:
        manifest = self._manifest_path()
        if os.path.exists(manifest):
            self._load_manifest()
        else:
            self._seg_of = array_module("I")
            self._off_of = array_module("Q")
            self._len_of = array_module("I")

        jpath = self._journal_path()
        frames, valid_len = _read_frames(jpath)

        if frames:
            ftype, body = frames[0]
            if ftype != _F_HEADER or len(body) != 4:
                raise StoreError("journal.log 缺少合法的 epoch 头帧")
            journal_epoch = struct.unpack(">I", body)[0]
        else:
            journal_epoch = self._epoch

        # 清掉所有临时文件（上次崩溃留下的半写 tmp 一律不参与一致性）
        for name in os.listdir(self._dir):
            if name.endswith(".tmp"):
                try:
                    os.unlink(os.path.join(self._dir, name))
                except OSError:
                    pass

        if journal_epoch < self._epoch:
            # 整理：新清单已发布、日志轮换还没完成（或旧日志残留）。
            os.path.exists(jpath) and os.unlink(jpath)
            self._start_epoch(self._epoch)
            self._cleanup_orphan_segments()
            self._recompute_frontiers()
            return
        if journal_epoch > self._epoch:
            # 整理：日志已带新 epoch 写入，但新清单未发布 → 轮换重放。
            if os.path.exists(manifest):
                os.unlink(manifest)
            self._epoch = journal_epoch
            self._applied = 0
            self._seg_of = array_module("I")
            self._off_of = array_module("Q")
            self._len_of = array_module("I")
            self._gens = {}
            self._active_name = {}
            self._seg_meta = {}
            self._next_seq = 1
            self._next_gen = 1
            self._next_seg = 1
        elif not frames and not os.path.exists(manifest):
            # 全新目录
            self._start_epoch(1)
            _fsync_dir(self._dir)
            self._recompute_frontiers()
            return

        # 重放当前 epoch 日志中尚未进入清单的部分。
        # 清单是某一时点的完整状态（applied 为该时点日志字节偏移），
        # 其之前的帧描述的变更已在清单里，绝不能再重放，否则会把
        # 已整理回收的条目重新加回索引。
        if valid_len < self._applied:
            raise StoreError("journal.log 有效长度小于清单已套用偏移")
        self._replay(frames, self._applied)

        # 撕裂尾帧截断（其批次整体未提交，段内对应孤儿字节随后一并截断）
        if os.path.exists(jpath) and valid_len < _file_size(jpath):
            with open(jpath, "r+b") as f:
                f.truncate(valid_len)
                f.flush()
                os.fsync(f.fileno())

        self._truncate_segments_to_meta()
        self._cleanup_orphan_segments()
        self._recompute_frontiers()

        if not frames:
            # 日志缺失或空文件（例如头部帧被撕裂后截断为 0）：重建头帧
            self._start_epoch(self._epoch)
        else:
            self._journal_fh = open(jpath, "ab+")
        self._resume_or_open_segment()

    def _start_epoch(self, epoch: int) -> None:
        # 轮换前先关闭旧日志句柄，避免文件描述符泄漏到 GC
        if self._journal_fh is not None:
            try:
                self._journal_fh.close()
            finally:
                self._journal_fh = None
        with open(self._journal_path(), "wb") as f:
            f.write(_frame(_F_HEADER, struct.pack(">I", epoch)))
            f.flush()
            os.fsync(f.fileno())
        self._journal_fh = open(self._journal_path(), "ab+")

    def _replay(self, frames: Sequence[Tuple[int, bytes]], skip_bytes: int) -> None:
        # 清单是某一时点的完整状态，applied 为该时点日志字节偏移；
        # 完全落在 applied 之前的帧其变更已在快照内，只重放其后的帧。
        pos = 0
        for ftype, body in frames:
            flen = _FH.size + len(body)
            end = pos + flen
            if end <= skip_bytes:
                pos = end
                continue
            if pos < skip_bytes < end:
                raise StoreError("清单套用偏移落在日志帧中间")
            if ftype == _F_REGISTER:
                gen, name = self._unpack_register(body)
                self._apply_register(gen, name)
            elif ftype == _F_RETIRE:
                gen, = struct.unpack(">I", body)
                self._apply_retire(gen)
            elif ftype == _F_APPEND:
                seg_id, items = self._unpack_append(body)
                self._apply_append(seg_id, items)
            elif ftype == _F_ACK:
                gen, ids = self._unpack_ack(body)
                self._apply_ack(gen, ids)
            elif ftype == _F_HEADER:
                pass
            else:
                raise StoreError(f"journal.log 出现未知帧类型 {ftype}")
            pos = end

    # ------------------------------------------------------------ 帧体编解码

    @staticmethod
    def _pack_register(gen: int, name: str) -> bytes:
        nb = name.encode("utf-8")
        return struct.pack(">IH", gen, len(nb)) + nb

    @staticmethod
    def _unpack_register(body: bytes) -> Tuple[int, str]:
        gen, nlen = struct.unpack_from(">IH", body, 0)
        name = body[6 : 6 + nlen].decode("utf-8")
        return gen, name

    @staticmethod
    def _pack_append(seg_id: int, offsets: Sequence[int], payloads: Sequence[bytes]) -> bytes:
        count = len(payloads)
        out = bytearray(struct.pack(">IIH", seg_id, offsets[0], count))
        base = offsets[0]
        for off, p in zip(offsets, payloads):
            out += struct.pack(">II", off - base, len(p))
        for p in payloads:
            out += p
        return bytes(out)

    @staticmethod
    def _unpack_append(body: bytes) -> Tuple[int, List[Tuple[int, int, bytes]]]:
        seg_id, base, count = struct.unpack_from(">IIH", body, 0)
        idx = 10
        items = []
        cursor = idx + 8 * count
        for _ in range(count):
            rel, plen = struct.unpack_from(">II", body, idx)
            idx += 8
            items.append((base + rel, plen, body[cursor : cursor + plen]))
            cursor += plen
        return seg_id, items

    @staticmethod
    def _pack_ack(gen: int, ids: Sequence[int]) -> bytes:
        out = struct.pack(">IH", gen, len(ids))
        out += b"".join(struct.pack(">I", i) for i in ids)
        return out

    @staticmethod
    def _unpack_ack(body: bytes) -> Tuple[int, List[int]]:
        gen, count = struct.unpack_from(">IH", body, 0)
        return gen, [x[0] for x in struct.iter_unpack(">I", body[6 : 6 + 4 * count])]

    # ------------------------------------------------------------ 重放应用

    def _grow_index(self, seq: int) -> None:
        idx = seq - 1
        have = len(self._seg_of)
        if idx >= have:
            self._seg_of.extend([_NO_SEG] * (idx + 1 - have))
            self._off_of.extend([0] * (idx + 1 - have))
            self._len_of.extend([0] * (idx + 1 - have))

    def _apply_register(self, gen: int, name: str) -> None:
        if gen in self._gens:
            return
        st = _GenState(gen, name, self._next_seq)
        self._gens[gen] = st
        self._active_name[name] = gen
        if gen >= self._next_gen:
            self._next_gen = gen + 1

    def _apply_retire(self, gen: int) -> None:
        st = self._gens.get(gen)
        if st is None:
            raise StoreError("journal.log 退订了未知代号")
        st.retired = True
        if self._active_name.get(st.name) == gen:
            del self._active_name[st.name]

    def _apply_append(self, seg_id: int, items: Sequence[Tuple[int, int, bytes]]) -> None:
        if seg_id >= self._next_seg:
            self._next_seg = seg_id + 1
        self._last_append_seg = seg_id
        meta_len = self._seg_meta.get(seg_id, 0)
        for off, plen, payload in items:
            seq = self._next_seq
            self._grow_index(seq)
            i = seq - 1
            self._seg_of[i] = seg_id
            self._off_of[i] = off
            self._len_of[i] = plen
            self._next_seq = seq + 1
            end = off + plen
            if end > meta_len:
                meta_len = end
        self._seg_meta[seg_id] = meta_len

    def _apply_ack(self, gen: int, ids: Sequence[int]) -> None:
        st = self._gens.get(gen)
        if st is None:
            raise StoreError("journal.log 确认了未知代号")
        bm = st.acks
        for seq in ids:
            bm.set(seq)
        # 推进 frontier：越过已确认项与已被整理回收（不可见）的序号
        f = st.frontier
        while f < self._next_seq:
            i = f - 1
            if self._seg_of[i] == _NO_SEG or bm.get(f):
                f += 1
            else:
                break
        st.frontier = f

    def _truncate_segments_to_meta(self) -> None:
        for seg_id, valid_len in list(self._seg_meta.items()):
            p = self._seg_path(seg_id)
            if not os.path.exists(p):
                continue
            if _file_size(p) > valid_len:
                with open(p, "r+b") as f:
                    f.truncate(valid_len)
                    f.flush()
                    os.fsync(f.fileno())

    def _cleanup_orphan_segments(self) -> None:
        referenced = set(self._seg_meta)
        for name in os.listdir(self._dir):
            if not (name.startswith("seg-") and name.endswith(".dat")):
                continue
            try:
                seg_id = int(name[4:-4])
            except ValueError:
                continue
            if seg_id not in referenced:
                try:
                    os.unlink(self._seg_path(seg_id))
                except OSError:
                    pass
        _fsync_dir(self._dir)

    def _recompute_frontiers(self) -> None:
        # frontier 只能越过"仍然存活且已确认"的序号；已被整理回收的序号
        # （seg_of == _NO_SEG）对该订阅本就不可见，不能让 frontier 卡在那里。
        for st in self._gens.values():
            f = max(st.start_seq, 1)
            while f < self._next_seq:
                i = f - 1
                if self._seg_of[i] == _NO_SEG:
                    f += 1  # 已回收：天然不可见，直接越过
                elif st.acks.get(f):
                    f += 1  # 存活但已确认
                else:
                    break
            st.frontier = f

    # ------------------------------------------------------------ 清单

    def _load_manifest(self) -> None:
        with open(self._manifest_path(), "rb") as f:
            blob = f.read()
        if len(blob) < 12 + 32:
            raise StoreError("manifest.bin 过短")
        magic, mlen, crc = struct.unpack_from(">III", blob, 0)
        if magic != _MAGIC_MANIFEST:
            raise StoreError("manifest.bin 魔数不符")
        if mlen != len(blob) or zlib.crc32(blob[12:]) & 0xFFFFFFFF != crc:
            raise StoreError("manifest.bin CRC 不符或被截断")
        (
            next_seq,
            next_gen,
            next_seg,
            epoch,
            applied,
            nseg,
            ngen,
            nentry,
        ) = struct.unpack_from(">IIIIIIII", blob, 12)
        pos = 12 + 32
        seg_ids = list(struct.iter_unpack(">I", blob[pos : pos + 4 * nseg]))
        pos += 4 * nseg
        seg_lens = list(struct.iter_unpack(">I", blob[pos : pos + 4 * nseg]))
        pos += 4 * nseg
        self._seg_meta = {s[0]: l[0] for s, l in zip(seg_ids, seg_lens)}

        self._gens = {}
        self._active_name = {}
        for _ in range(ngen):
            (gen, start_seq, retired, nlen) = struct.unpack_from(">IIBH", blob, pos)
            pos += 11
            name = blob[pos : pos + nlen].decode("utf-8")
            pos += nlen
            bmlen, = struct.unpack_from(">I", blob, pos)
            pos += 4
            bm = _Bitmap(bytearray(blob[pos : pos + bmlen]))
            pos += bmlen
            st = _GenState(gen, name, start_seq, bool(retired), bm)
            self._gens[gen] = st
            if not retired:
                self._active_name[name] = gen

        self._next_seq = next_seq
        self._next_gen = next_gen
        self._next_seg = next_seg
        self._epoch = epoch
        self._applied = applied
        self._seg_of = array_module("I", [_NO_SEG] * (next_seq - 1))
        self._off_of = array_module("Q", [0] * (next_seq - 1))
        self._len_of = array_module("I", [0] * (next_seq - 1))
        for _ in range(nentry):
            seq, seg_id, off, plen = struct.unpack_from(">IIQI", blob, pos)
            pos += 20
            i = seq - 1
            self._seg_of[i] = seg_id
            self._off_of[i] = off
            self._len_of[i] = plen

    def _write_manifest(self, seg_meta: Dict[int, int], entries: Sequence[Tuple[int, int, int, int]]) -> None:
        out = bytearray()
        gens = sorted(self._gens.values(), key=lambda s: s.generation)
        out += struct.pack(
            ">IIIIIIII",
            self._next_seq,
            self._next_gen,
            self._next_seg,
            self._epoch,
            self._applied,
            len(seg_meta),
            len(gens),
            len(entries),
        )
        out += b"".join(struct.pack(">I", sid) for sid in sorted(seg_meta))
        out += b"".join(struct.pack(">I", seg_meta[sid]) for sid in sorted(seg_meta))
        for st in gens:
            nb = st.name.encode("utf-8")
            out += struct.pack(">IIBH", st.generation, st.start_seq, int(st.retired), len(nb))
            out += nb
            bm = bytes(st.acks.data)
            out += struct.pack(">I", len(bm)) + bm
        for seq, seg_id, off, plen in entries:
            out += struct.pack(">IIQI", seq, seg_id, off, plen)

        header = struct.pack(">III", _MAGIC_MANIFEST, 12 + len(out), zlib.crc32(out) & 0xFFFFFFFF)
        tmp = self._manifest_path() + ".tmp"
        with open(tmp, "wb") as f:
            f.write(header + bytes(out))
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, self._manifest_path())
        _fsync_dir(self._dir)

    # ------------------------------------------------------------ 段管理

    def _activate_segment_for_append(self) -> None:
        if self._active_seg is not None:
            return
        # 段号严格单调、永不复用：next_seg 始终是"下一个未使用段号"。
        # 已有段（来自清单或日志重放）只通过 meta 追踪，不会再被追加写入。
        seg_id = self._next_seg
        self._next_seg += 1
        self._seg_meta[seg_id] = 0
        self._active_seg = seg_id
        self._seg_fh = open(self._seg_path(seg_id), "ab+")
        self._seg_fh.seek(0, os.SEEK_END)
        _fsync_dir(self._dir)

    def _resume_or_open_segment(self) -> None:
        """重开后选择活动段：仅续用日志里最后一个 append 段。

        该段的已提交内容已在重放中登记；续用时不能新取段号，否则会与
        清单记录的 next_seg 冲突。没有任何 append 历史时保持未激活，
        让首次 append 时再按 next_seg 严格取号（避免凭空制造幽灵空段）。
        """
        if self._active_seg is not None:
            return
        seg_id = self._last_append_seg
        if seg_id is not None and seg_id in self._seg_meta:
            self._active_seg = seg_id
            self._seg_fh = open(self._seg_path(seg_id), "ab+")
            self._seg_fh.seek(0, os.SEEK_END)

    def _roll_segment_if_needed(self, batch_size: int) -> None:
        cur = self._seg_meta[self._active_seg]
        if cur > 0 and cur + batch_size > SEG_CAP:
            self._seg_fh.flush()
            os.fsync(self._seg_fh.fileno())
            self._seg_fh.close()
            seg_id = self._next_seg
            self._next_seg += 1
            self._seg_meta[seg_id] = 0
            self._active_seg = seg_id
            self._seg_fh = open(self._seg_path(seg_id), "ab+")
            _fsync_dir(self._dir)

    def _read_handle(self, seg_id: int):
        fh = self._read_fhs.get(seg_id)
        if fh is None:
            if len(self._read_fhs) >= 8:
                old = next(iter(self._read_fhs))
                self._read_fhs.pop(old).close()
            fh = open(self._seg_path(seg_id), "rb")
            self._read_fhs[seg_id] = fh
        return fh

    def _read_payload(self, seq: int) -> bytes:
        i = seq - 1
        seg_id = self._seg_of[i]
        if seg_id == _NO_SEG:
            raise StoreError(f"序号 {seq} 已被整理回收")
        fh = self._read_handle(seg_id)
        fh.seek(self._off_of[i])
        data = fh.read(self._len_of[i])
        if len(data) != self._len_of[i]:
            raise StoreError(f"序号 {seq} 的负载段读取不完整")
        return data

    # ------------------------------------------------------------ 公共 API

    def _require_open(self) -> None:
        if self._closed:
            raise StoreError("store 已关闭")

    def _require_gen(self, name: str, generation: int) -> _GenState:
        st = self._gens.get(generation)
        if st is None or st.name != name:
            raise KeyError(f"订阅代号 {generation} 未知或已失效")
        if st.retired:
            raise KeyError(f"订阅代号 {generation} 已退订失效")
        return st

    def register(self, name: str) -> int:
        """登记订阅方，返回新的整数代号（每代订阅都换新代号）。"""
        self._require_open()
        if not isinstance(name, str) or not name:
            raise ValueError("name 必须是非空字符串")
        if name in self._active_name:
            raise ValueError(f"{name!r} 已在订阅中，需先 retire 当前代号")
        gen = self._next_gen
        body = self._pack_register(gen, name)
        self._journal_fh.write(_frame(_F_REGISTER, body))
        self._journal_fh.flush()
        os.fsync(self._journal_fh.fileno())
        self._apply_register(gen, name)
        return gen

    def retire(self, name: str, generation: int) -> None:
        """退订指定名称的指定代号；退订后该名称可重新订阅。"""
        self._require_open()
        st = self._require_gen(name, generation)
        if st.retired:
            return  # 退订幂等
        self._journal_fh.write(_frame(_F_RETIRE, struct.pack(">I", generation)))
        self._journal_fh.flush()
        os.fsync(self._journal_fh.fileno())
        self._apply_retire(generation)

    def append(self, payloads: Sequence[bytes]) -> List[int]:
        """原子登记一批 1–64 条、每条 32–2048 字节的摘要。

        返回本批连续序号（从 1 起）。整批要么全部可被各方读到，要么
        重开后整批不存在。
        """
        self._require_open()
        if not isinstance(payloads, (list, tuple)):
            payloads = list(payloads)
        if not (1 <= len(payloads) <= 64):
            raise ValueError("每批必须包含 1 至 64 条摘要")
        for p in payloads:
            if not isinstance(p, (bytes, bytearray)):
                raise ValueError("摘要必须是 bytes")
            if not (32 <= len(p) <= 2048):
                raise ValueError("每条摘要长度必须在 32 至 2048 字节之间")

        self._activate_segment_for_append()
        batch_size = sum(len(p) for p in payloads)
        self._roll_segment_if_needed(batch_size)
        seg_id = self._active_seg
        seg_len_before = self._seg_meta[seg_id]

        if self._observe is not None:
            # 可暂停时点 a：本批负载尚未写段、日志帧尚未提交
            self._observe("append")

        offsets = []
        try:
            off = _file_size(self._seg_path(seg_id))
            for p in payloads:
                offsets.append(off)
                self._seg_fh.write(p)
                off += len(p)
            self._seg_fh.flush()
            os.fsync(self._seg_fh.fileno())
        except BaseException:
            # 半写负载回滚，保持段文件与内存视图一致
            self._seg_fh.truncate(seg_len_before)
            self._seg_fh.flush()
            os.fsync(self._seg_fh.fileno())
            raise

        if self._observe is not None:
            # 可暂停时点 b：负载已落段但日志帧未提交。
            # 此处崩溃会留下段内孤儿字节，重开时按日志重放结果截断。
            self._observe("append")

        body = self._pack_append(seg_id, offsets, payloads)
        self._journal_fh.write(_frame(_F_APPEND, body))
        self._journal_fh.flush()
        os.fsync(self._journal_fh.fileno())

        start = self._next_seq
        self._apply_append(seg_id, [(o, len(p), p) for o, p in zip(offsets, payloads)])
        return list(range(start, start + len(payloads)))

    def read(
        self, name: str, generation: int, from_seq: int, limit: int
    ) -> List[Tuple[int, bytes]]:
        """从 from_seq（含）起按序号返回至多 limit 条该订阅未确认项。"""
        self._require_open()
        st = self._require_gen(name, generation)
        if not isinstance(limit, int) or not (1 <= limit <= 1024):
            raise ValueError("limit 必须是 1 至 1024 的整数")
        if not isinstance(from_seq, int) or from_seq < 1:
            raise ValueError("from_seq 必须是 >= 1 的整数")

        out: List[Tuple[int, bytes]] = []
        seq = max(from_seq, st.frontier)
        while seq < self._next_seq and len(out) < limit:
            i = seq - 1
            if self._seg_of[i] != _NO_SEG and not st.acks.get(seq):
                out.append((seq, self._read_payload(seq)))
            seq += 1
        return out

    def allow_ack(self, name: str, generation: int, ids: Sequence[int]) -> int:
        """乱序确认一批编号；重复确认视为成功。

        编号未知（未登记/越界/已回收）或不属于该订阅的领取范围时，
        整批拒绝（不写入任何确认）并抛 ValueError；代号失效抛 KeyError。
        返回本批去重后的编号数量。
        """
        self._require_open()
        st = self._require_gen(name, generation)
        if not isinstance(ids, (list, tuple)):
            ids = list(ids)
        if len(ids) == 0:
            return 0
        uniq = set()
        for x in ids:
            if not isinstance(x, int):
                raise ValueError("确认编号必须是整数")
            if x < 1 or x >= self._next_seq or self._seg_of[x - 1] == _NO_SEG:
                raise ValueError(f"编号 {x} 未登记或已回收，整批拒绝")
            if x < st.start_seq:
                raise ValueError(f"编号 {x} 不属于代号 {generation} 的订阅范围，整批拒绝")
            uniq.add(x)

        ordered = sorted(uniq)
        if self._observe is not None:
            # 可暂停时点：确认帧尚未提交
            self._observe("ack")
        self._journal_fh.write(_frame(_F_ACK, self._pack_ack(generation, ordered)))
        self._journal_fh.flush()
        os.fsync(self._journal_fh.fileno())
        self._apply_ack(generation, ordered)
        return len(ordered)

    def compact(self) -> None:
        """回收所有合格接收方均已确认或退订的记录。

        整理期间旧文件始终自洽；新清单原子发布 + 日志按 epoch 轮换，
        任意半写时点崩溃，重开后均可继续追加、确认与再次整理。
        """
        self._require_open()

        def done_by_all(seq: int) -> bool:
            for st in self._gens.values():
                if seq < st.start_seq:
                    continue  # 该代订阅在这条之后才建立，无领取资格
                if st.retired or st.acks.get(seq):
                    continue
                return False
            return True

        live: List[int] = []
        for seq in range(1, self._next_seq):
            i = seq - 1
            if self._seg_of[i] != _NO_SEG and not done_by_all(seq):
                live.append(seq)

        new_meta: Dict[int, int] = {}
        new_entries: List[Tuple[int, int, int, int]] = []
        new_seg: Optional[int] = None
        new_fh = None
        try:
            if live:
                new_seg = self._next_seg
                self._next_seg += 1
                new_meta[new_seg] = 0
                tmp_path = self._seg_path(new_seg) + ".tmp"
                new_fh = open(tmp_path, "wb")
                _fsync_dir(self._dir)
                out_off = 0
                for seq in live:
                    i = seq - 1
                    payload = self._read_payload(seq)
                    new_fh.write(payload)
                    new_entries.append((seq, new_seg, out_off, len(payload)))
                    out_off += len(payload)
                new_fh.flush()
                os.fsync(new_fh.fileno())
                new_fh.close()
                new_fh = None
                new_meta[new_seg] = out_off
                # 先把新段原子改名到位：保证清单一旦发布，引用的段必然存在
                os.rename(tmp_path, self._seg_path(new_seg))
                _fsync_dir(self._dir)

            if self._observe is not None:
                # 可暂停时点 1：新段已就位，清单尚未发布（崩溃后重开仍走旧状态）
                self._observe("compact")

            self._epoch += 1
            # 日志即将轮换为仅含头帧的新文件；清单记录头帧结束处的套用
            # 偏移，重开时只重放头帧之后写入的业务帧。
            self._applied = _HEADER_FRAME_LEN
            self._write_manifest(new_meta, new_entries)

            # 清单发布后切换内存索引
            new_seg_of = array_module("I", [_NO_SEG] * (self._next_seq - 1))
            new_off_of = array_module("Q", [0] * (self._next_seq - 1))
            new_len_of = array_module("I", [0] * (self._next_seq - 1))
            for seq, seg_id, off, plen in new_entries:
                i = seq - 1
                new_seg_of[i] = seg_id
                new_off_of[i] = off
                new_len_of[i] = plen
            self._seg_of = new_seg_of
            self._off_of = new_off_of
            self._len_of = new_len_of

            if self._observe is not None:
                # 可暂停时点 2：新清单已发布，日志尚未轮换
                # （崩溃后重开：清单元数据领先日志，按新 epoch 重建日志）
                self._observe("compact")

            # 关闭所有段句柄并轮换日志
            if self._seg_fh is not None:
                self._seg_fh.close()
                self._seg_fh = None
            for fh in self._read_fhs.values():
                fh.close()
            self._read_fhs.clear()
            self._active_seg = None

            old_meta = self._seg_meta
            self._seg_meta = new_meta
            self._start_epoch(self._epoch)  # 新 epoch 日志，原子 wb 替换
            _fsync_dir(self._dir)

            for old_id in old_meta:
                try:
                    os.unlink(self._seg_path(old_id))
                except FileNotFoundError:
                    pass
            _fsync_dir(self._dir)
            self._recompute_frontiers()
            # 不预分配新段：下一次 append 时再按 next_seg 严格取号，
            # 保证清单中的 next_seg 与磁盘段号始终一致。
        finally:
            if new_fh is not None:
                new_fh.close()

    def close(self) -> None:
        if self._closed:
            return
        for fh in self._read_fhs.values():
            fh.close()
        self._read_fhs.clear()
        if self._seg_fh is not None:
            self._seg_fh.close()
            self._seg_fh = None
        if self._journal_fh is not None:
            self._journal_fh.close()
            self._journal_fh = None
        self._closed = True

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ------------------------------------------------------------ 观察辅助

    def stats(self) -> Dict[str, int]:
        """便于核验的内部计数（非业务契约的一部分）。"""
        live = sum(1 for x in self._seg_of if x != _NO_SEG)
        outstanding = 0
        for st in self._gens.values():
            if st.retired:
                continue
            for seq in range(st.start_seq, self._next_seq):
                if self._seg_of[seq - 1] != _NO_SEG and not st.acks.get(seq):
                    outstanding += 1
        return {
            "next_seq": self._next_seq - 1,
            "next_gen": self._next_gen,
            "epoch": self._epoch,
            "live_records": live,
            "outstanding": outstanding,
            "segments": len(self._seg_meta),
        }


# ---------------------------------------------------------------- 小工具


def _file_size(path: str) -> int:
    return os.stat(path).st_size


def open_store(
    path: str, observe: Optional[Callable[[str], None]] = None
) -> Store:
    """打开（不存在则创建）一个 ridge_spool 存储目录。

    observe: 可选回调，在追加 ``"append"``、确认 ``"ack"``、整理
    ``"compact"`` 的可暂停时点被调用；回调内抛异常可用于故障注入，
    存储在重开后保持一致。
    """
    return Store(path, observe=observe)
