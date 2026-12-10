"""固定种子的波形摘要生成器（确定性，可逐序号复算，不常驻内存）。"""

import random

SEED = 20261210
PAYLOAD_LEN = 1024
# 摘要布局：6 字节魔数 + 2 字节保留 + 8 字节序号 + 随机字节，便于逐 party 复算
_PREFIX = b"RSWAVE\x00\x00"


def _make(seq: int) -> bytes:
    rng = random.Random(SEED ^ (seq * 0x9E3779B1 & 0xFFFFFFFF))
    body = bytes(rng.getrandbits(8) for _ in range(PAYLOAD_LEN - 16))
    return _PREFIX + seq.to_bytes(8, "big") + body


def make_payload(seq: int) -> bytes:
    """按序号生成确定性 1024 字节摘要。"""
    return _make(seq)


def check_payload(seq: int, payload: bytes) -> bool:
    return payload == _make(seq)
